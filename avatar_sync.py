"""微信 4.x / AstrWeChat 旁路头像同步模块（0 Hook）。

支持两种零 Hook 同步源：
1. **AstrWeChat / WeFlow 缓存免密钥同步（推荐，零配置）**：
   直接读取 AstrWeChat 维护的明文缓存 `%APPDATA%/weflow/cache/contacts.json` 中的
   `avatarUrl`（高清微信头像地址）并按 URL 增量下载；同步读取同目录 `bridge/config.json`
   里的 `bot_wxid` 自动标出机器人自身头像，完全无需数据库密钥。
2. **微信 4.x `head_image.db` 离线只读同步（可选，纯离线无外网请求）**：
   先将 `head_image.db`（及 `-wal`）复制到私有临时目录，再按 SQLCipher 4 规范离线解密并读取
   `head_image(username, image_buffer)`；读取完毕后立即销毁临时目录，不留明文副本。
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
import json
import os
import pathlib
import re
import shutil
import sqlite3
import struct
import tempfile
import unicodedata
import urllib.request
from typing import Any, Callable

_SQLITE_HEADER = b"SQLite format 3\x00"
_PAGE_SIZE = 4096
_SALT_SIZE = 16
_IV_SIZE = 16


def wxid_to_int(wxid: str) -> int:
    """与 AstrWeChat state._wxid_to_int 完全一致的确定性 OneBot user_id 映射。"""
    identity = unicodedata.normalize("NFKC", str(wxid or "").strip()).casefold()
    if not identity:
        return 1
    digest = hashlib.blake2s(identity.encode("utf-8"), digest_size=8).digest()
    return (int.from_bytes(digest, "big") % (2**31 - 1)) + 1


def detect_image_ext(data: bytes) -> str | None:
    """根据图片魔数识别扩展名；非有效图片返回 None。"""
    if not data or len(data) < 16:
        return None
    if data[:3] == b"\xff\xd8\xff":
        return ".jpg"
    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return ".png"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return ".gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return ".webp"
    return None


def _aes_cbc_decrypt(key: bytes, iv: bytes, ciphertext: bytes) -> bytes:
    """支持 cryptography 与 pycryptodome 两种常见后端的 AES-256-CBC 解密。"""
    try:
        from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

        dec = Cipher(algorithms.AES(key), modes.CBC(iv)).decryptor()
        return dec.update(ciphertext) + dec.finalize()
    except ImportError:
        pass
    try:
        from Crypto.Cipher import AES

        return AES.new(key, AES.MODE_CBC, iv).decrypt(ciphertext)
    except ImportError as exc:
        raise RuntimeError(
            "缺少 AES 解密依赖：请在 AstrBot Python 环境中安装 cryptography 或 pycryptodome"
        ) from exc


def _merge_wal_into_pages(db_bytes: bytes, wal_bytes: bytes | None,
                          page_size: int = _PAGE_SIZE) -> list[bytearray]:
    """将尚未 checkpoint 的加密 WAL 帧按页号覆盖到主库页数组上。"""
    total_pages = len(db_bytes) // page_size
    pages = [
        bytearray(db_bytes[i * page_size : (i + 1) * page_size])
        for i in range(total_pages)
    ]
    if not wal_bytes or len(wal_bytes) < 32:
        return pages

    magic = struct.unpack(">I", wal_bytes[0:4])[0]
    if magic not in (0x377F0682, 0x377F0683):
        return pages
    wal_ps = struct.unpack(">I", wal_bytes[8:12])[0]
    if wal_ps != page_size:
        return pages
    salt1, salt2 = wal_bytes[16:20], wal_bytes[20:24]

    frame_size = 24 + page_size
    offset = 32
    committed: dict[int, bytes] = {}
    pending: dict[int, bytes] = {}

    while offset + frame_size <= len(wal_bytes):
        header = wal_bytes[offset : offset + 24]
        pgno, db_size = struct.unpack(">II", header[0:8])
        f_salt1, f_salt2 = header[8:12], header[12:16]
        if f_salt1 != salt1 or f_salt2 != salt2 or pgno == 0:
            break
        page_data = wal_bytes[offset + 24 : offset + frame_size]
        pending[pgno] = page_data
        if db_size > 0:
            committed.update(pending)
            pending.clear()
        offset += frame_size

    # 若最后一笔未显式标 db_size（极少见），仅应用已提交帧即可保证一致性
    for pgno, page_data in committed.items():
        idx = pgno - 1
        while len(pages) <= idx:
            pages.append(bytearray(page_size))
        pages[idx] = bytearray(page_data)
    return pages


def _derive_sqlcipher_keys(key_bytes: bytes, salt: bytes, *,
                           kdf_iter: int, hash_name: str,
                           raw_enc_key: bool = False) -> tuple[bytes, bytes]:
    if raw_enc_key:
        enc_key = key_bytes
    else:
        enc_key = hashlib.pbkdf2_hmac(hash_name, key_bytes, salt, kdf_iter, dklen=32)
    mac_salt = bytes(b ^ 0x3A for b in salt)
    mac_key = hashlib.pbkdf2_hmac(hash_name, enc_key, mac_salt, 2, dklen=32)
    return enc_key, mac_key


def _verify_page_hmac(page: bytes, page_no: int, mac_key: bytes, *,
                      reserve: int, hash_name: str, hmac_size: int) -> bool:
    start = _SALT_SIZE if page_no == 1 else 0
    mac_offset = len(page) - hmac_size
    iv_end = len(page) - reserve + _IV_SIZE
    # HMAC 覆盖：密文 + IV + 小端页号（4 字节）
    payload = bytes(page[start:iv_end]) + struct.pack("<I", page_no)
    digest = hmac.new(mac_key, payload, hash_name).digest()
    return hmac.compare_digest(digest, bytes(page[mac_offset:]))


def decrypt_sqlcipher_bytes(db_bytes: bytes, key_hex: str,
                            wal_bytes: bytes | None = None) -> bytes:
    """离线解密 SQLCipher 4（及 3 兼容）数据库字节流，返回标准明文 SQLite 字节。"""
    if db_bytes.startswith(_SQLITE_HEADER):
        return db_bytes

    cleaned = "".join(ch for ch in str(key_hex or "").strip() if ch in "0123456789abcdefABCDEF")
    if len(cleaned) == 96:
        # 兼容部分工具导出的 64 位 key + 32 位 salt 拼接格式
        cleaned = cleaned[:64]
    if len(cleaned) != 64:
        raise ValueError("微信数据库密钥格式错误：应为 64 位十六进制字符串")
    key_bytes = bytes.fromhex(cleaned)

    if len(db_bytes) < _PAGE_SIZE:
        raise ValueError("数据库文件过小或为空")

    pages = _merge_wal_into_pages(db_bytes, wal_bytes, _PAGE_SIZE)
    if not pages:
        raise ValueError("数据库页为空")

    page1 = bytes(pages[0])
    salt = page1[:_SALT_SIZE]

    # 按常见程度依次探测 SQLCipher 配置（WeChat 4.x 默认为第一项：SQLCipher 4）
    profiles = (
        # (name, kdf_iter, hash_name, hmac_size, reserve, raw_enc_key)
        ("sqlcipher4", 256000, "sha512", 64, 80, False),
        ("sqlcipher4_raw", 0, "sha512", 64, 80, True),
        ("sqlcipher3_sha1", 64000, "sha1", 20, 48, False),
        ("sqlcipher3_sha512", 64000, "sha512", 64, 80, False),
    )

    chosen = None
    enc_key = mac_key = b""
    for prof in profiles:
        _name, kdf_iter, hash_name, hmac_size, reserve, raw_flag = prof
        ek, mk = _derive_sqlcipher_keys(
            key_bytes, salt, kdf_iter=kdf_iter,
            hash_name=hash_name, raw_enc_key=raw_flag,
        )
        if _verify_page_hmac(page1, 1, mk, reserve=reserve,
                             hash_name=hash_name, hmac_size=hmac_size):
            chosen = prof
            enc_key, mac_key = ek, mk
            break

    if chosen is None:
        raise ValueError("密钥校验失败（HMAC 不匹配），请核对 64 位微信数据库密钥")

    _name, _kdf, hash_name, hmac_size, reserve, _raw = chosen
    out = bytearray()
    for idx, raw_page in enumerate(pages, start=1):
        page = bytes(raw_page)
        if len(page) != _PAGE_SIZE:
            continue
        iv_start = _PAGE_SIZE - reserve
        iv = page[iv_start : iv_start + _IV_SIZE]
        if idx == 1:
            cipher_data = page[_SALT_SIZE:iv_start]
            plain = _aes_cbc_decrypt(enc_key, iv, cipher_data)
            out.extend(_SQLITE_HEADER)
            out.extend(plain)
            out.extend(b"\x00" * reserve)
        else:
            cipher_data = page[0:iv_start]
            plain = _aes_cbc_decrypt(enc_key, iv, cipher_data)
            out.extend(plain)
            out.extend(b"\x00" * reserve)
    return bytes(out)


def resolve_db_storage(base_path: str) -> pathlib.Path | None:
    """兼容传入账号目录、xwechat_files 目录或 db_storage 目录本身。"""
    if not base_path:
        return None
    root = pathlib.Path(base_path.strip())
    if not root.exists():
        return None
    if (root / "head_image" / "head_image.db").is_file():
        return root
    if (root / "db_storage" / "head_image" / "head_image.db").is_file():
        return root / "db_storage"
    # 传入了 xwechat_files 根目录时，自动挑最近修改的账号目录
    candidates = sorted(
        root.glob("*/db_storage/head_image/head_image.db"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    if candidates:
        return candidates[0].parent.parent
    return None


def _copy_and_decrypt_to(src_db: pathlib.Path, key_hex: str,
                         tmp_dir: pathlib.Path, out_name: str) -> pathlib.Path:
    """只读复制原库与 -wal 到临时目录并解密为明文 SQLite。"""
    db_copy = tmp_dir / f"enc_{out_name}"
    shutil.copy2(src_db, db_copy)
    wal_src = src_db.with_name(src_db.name + "-wal")
    wal_bytes = None
    if wal_src.is_file():
        wal_copy = tmp_dir / f"enc_{out_name}-wal"
        shutil.copy2(wal_src, wal_copy)
        wal_bytes = wal_copy.read_bytes()
    plain = decrypt_sqlcipher_bytes(db_copy.read_bytes(), key_hex, wal_bytes)
    out_path = tmp_dir / out_name
    out_path.write_bytes(plain)
    return out_path


def _read_contact_names(contact_sqlite: pathlib.Path) -> dict[str, str]:
    """从解密后的 contact.db 读取 username -> 显示名（备注 > 昵称 > 微信号）。"""
    names: dict[str, str] = {}
    conn = sqlite3.connect(f"file:{contact_sqlite}?mode=ro", uri=True)
    try:
        cur = conn.execute("PRAGMA table_info(contact)")
        cols = {row[1] for row in cur.fetchall()}
        if "username" not in cols:
            return names
        name_cols = [c for c in ("remark", "nick_name", "alias") if c in cols]
        if not name_cols:
            return names
        sql = f"SELECT username, {', '.join(name_cols)} FROM contact"
        for row in conn.execute(sql):
            u = str(row[0] or "").strip()
            if not u:
                continue
            for val in row[1:]:
                s = str(val or "").strip()
                if s:
                    names[u] = s[:40]
                    break
    except sqlite3.Error:
        return names
    finally:
        conn.close()
    return names


def _read_head_images(head_sqlite: pathlib.Path) -> list[tuple[str, bytes]]:
    """从解密后的 head_image.db 读取 (username, image_bytes) 列表。"""
    rows: list[tuple[str, bytes]] = []
    conn = sqlite3.connect(f"file:{head_sqlite}?mode=ro", uri=True)
    try:
        tables = [
            r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        ]
        target_table = "head_image" if "head_image" in tables else ""
        if not target_table:
            for t in tables:
                if "head" in t.lower():
                    target_table = t
                    break
        if not target_table:
            return rows
        cols = [
            r[1] for r in conn.execute(f'PRAGMA table_info("{target_table}")').fetchall()
        ]
        user_col = next((c for c in ("username", "usrName", "user_name") if c in cols), "")
        buf_col = next((c for c in ("image_buffer", "smallHeadBuf", "buffer", "data") if c in cols), "")
        if not user_col or not buf_col:
            return rows
        for u, buf in conn.execute(f'SELECT "{user_col}", "{buf_col}" FROM "{target_table}"'):
            uname = str(u or "").strip()
            if not uname or not isinstance(buf, (bytes, bytearray, memoryview)):
                continue
            raw = bytes(buf)
            if detect_image_ext(raw):
                rows.append((uname, raw))
    finally:
        conn.close()
    return rows


def sync_wechat_avatars(
    db_dir: str,
    key_hex: str,
    avatar_dir: pathlib.Path,
    existing_index: dict[str, dict[str, Any]],
    *,
    force: bool = False,
) -> dict[str, Any]:
    """执行一次离线头像同步，返回统计信息与更新后的元数据字典。

    注意：
    - 不会覆盖 source == "manual" 的手动上传头像（除非 force=True）。
    - 只写发生变化的图片（按 sha1 比对），换头像时自动更新并清掉旧描述。
    """
    db_storage = resolve_db_storage(db_dir)
    if db_storage is None:
        return {"ok": False, "error": "未找到 db_storage/head_image/head_image.db，请检查微信数据目录配置"}
    head_db = db_storage / "head_image" / "head_image.db"
    if not head_db.is_file():
        return {"ok": False, "error": f"头像库不存在：{head_db}"}

    avatar_dir.mkdir(parents=True, exist_ok=True)
    updated = 0
    unchanged = 0
    skipped_manual = 0
    total = 0
    contact_names: dict[str, str] = {}

    with tempfile.TemporaryDirectory(prefix="rg_avatar_sync_") as td:
        tmp_dir = pathlib.Path(td)
        try:
            plain_head = _copy_and_decrypt_to(head_db, key_hex, tmp_dir, "head_image.sqlite")
        except Exception as exc:  # noqa: BLE001
            return {"ok": False, "error": str(exc)}

        # contact.db 为可选，用来给同步到的头像补全好友备注/昵称
        for rel in ("contact/contact.db", "Contact/contact.db"):
            cdb = db_storage / rel
            if cdb.is_file():
                try:
                    plain_contact = _copy_and_decrypt_to(cdb, key_hex, tmp_dir, "contact.sqlite")
                    contact_names = _read_contact_names(plain_contact)
                except Exception:  # noqa: BLE001
                    contact_names = {}
                break

        try:
            items = _read_head_images(plain_head)
        except Exception as exc:  # noqa: BLE001
            return {"ok": False, "error": f"读取 head_image 表失败：{exc}"}

    import time as _time

    now = int(_time.time())
    acct_dir = db_storage.parent.name if db_storage.name.lower() == "db_storage" else ""
    self_wxids: set[str] = set()
    if acct_dir:
        self_wxids.add(acct_dir)
        m_acct = re.match(r"^(.+)_[0-9a-fA-F]{4}$", acct_dir)
        if m_acct:
            self_wxids.add(m_acct.group(1))

    new_index = {str(k): dict(v) for k, v in (existing_index or {}).items()
                 if isinstance(v, dict)}

    for username, raw in items:
        if "@chatroom" in username:
            # 跳过群聊拼图头像，只同步个人用户头像
            continue
        ext = detect_image_ext(raw)
        if not ext:
            continue
        total += 1
        uid = str(wxid_to_int(username))
        sha1 = hashlib.sha1(raw).hexdigest()
        is_self = username in self_wxids
        prev = new_index.get(uid) or {}
        if prev.get("source") == "manual" and not force:
            skipped_manual += 1
            if not prev.get("wxid"):
                prev["wxid"] = username
            if not prev.get("name") and contact_names.get(username):
                prev["name"] = contact_names[username]
            if is_self:
                prev["is_self"] = True
            new_index[uid] = prev
            continue

        fname = f"{uid}{ext}"
        target = avatar_dir / fname
        if prev.get("sha1") == sha1 and prev.get("file") == fname and target.is_file():
            unchanged += 1
            if contact_names.get(username) and not prev.get("name"):
                prev["name"] = contact_names[username]
            if not prev.get("wxid"):
                prev["wxid"] = username
            if is_self:
                prev["is_self"] = True
            new_index[uid] = prev
            continue

        # 清理旧扩展名残留文件
        old_file = str(prev.get("file") or "")
        if old_file and old_file != fname:
            try:
                (avatar_dir / pathlib.Path(old_file).name).unlink(missing_ok=True)
            except OSError:
                pass

        target.write_bytes(raw)
        desc = prev.get("desc", "") if prev.get("desc_sha1") == sha1 else ""
        desc_sha1 = sha1 if desc else ""
        rec: dict[str, Any] = {
            "file": fname,
            "sha1": sha1,
            "name": contact_names.get(username) or prev.get("name") or username,
            "wxid": username,
            "source": "wechat_db",
            "desc": desc,
            "desc_sha1": desc_sha1,
            "updated_at": now,
        }
        if is_self or prev.get("is_self"):
            rec["is_self"] = True
        new_index[uid] = rec
        updated += 1

    return {
        "ok": True,
        "mode": "wechat_db",
        "total": total,
        "updated": updated,
        "unchanged": unchanged,
        "skipped_manual": skipped_manual,
        "index": new_index,
    }


_SKIP_SYSTEM_USERS = frozenset({
    "filehelper", "weixin", "fmessage", "newsapp", "floatbottle",
    "medianote", "qmessage", "tmessage", "weibo", "qqmail",
})


def resolve_weflow_contacts_json(hint_path: str = "") -> pathlib.Path | None:
    """定位 AstrWeChat / WeFlow 明文联系人缓存 `cache/contacts.json`（免密钥）。"""
    hint = str(hint_path or "").strip()
    if hint:
        p = pathlib.Path(hint)
        if p.is_file() and p.suffix.lower() == ".json":
            return p
        for sub in (p / "cache" / "contacts.json", p / "contacts.json"):
            if sub.is_file():
                return sub

    candidates: list[pathlib.Path] = []
    appdata = os.environ.get("APPDATA", "").strip()
    if appdata:
        candidates.append(pathlib.Path(appdata) / "weflow" / "cache" / "contacts.json")
    home = pathlib.Path.home()
    candidates.extend([
        home / "AppData" / "Roaming" / "weflow" / "cache" / "contacts.json",
        home / "Library" / "Application Support" / "weflow" / "cache" / "contacts.json",
        home / ".config" / "weflow" / "cache" / "contacts.json",
    ])
    for c in candidates:
        try:
            if c.is_file():
                return c
        except OSError:
            continue
    return None


def _read_weflow_bot_wxid(contacts_json: pathlib.Path) -> str:
    """从同级 bridge/config.json 读取 bot_wxid（仅此一字段，用于识别机器人自身头像）。"""
    for cfg_path in (
        contacts_json.parent.parent / "bridge" / "config.json",
        contacts_json.parent / "bridge" / "config.json",
    ):
        try:
            if cfg_path.is_file():
                data = json.loads(cfg_path.read_text(encoding="utf-8-sig"))
                if isinstance(data, dict):
                    val = str(data.get("bot_wxid") or "").strip()
                    if val:
                        return val
        except Exception:  # noqa: BLE001
            continue
    return ""


def _download_avatar_bytes(url: str, *, timeout: float = 8.0,
                           max_bytes: int = 4 * 1024 * 1024) -> bytes | None:
    """安全拉取 http(s) 头像图片字节，限制体积与超时。"""
    u = str(url or "").strip()
    if not u.startswith(("http://", "https://")):
        return None
    req = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read(max_bytes + 1)
    except Exception:  # noqa: BLE001
        return None
    if not raw or len(raw) > max_bytes:
        return None
    return raw


def sync_weflow_contacts_avatars(
    contacts_path: str | pathlib.Path,
    avatar_dir: pathlib.Path,
    existing_index: dict[str, dict[str, Any]],
    *,
    bot_wxid: str = "",
    force: bool = False,
    fetcher: Callable[[str], bytes | None] | None = None,
) -> dict[str, Any]:
    """从 AstrWeChat/WeFlow 明文缓存 `contacts.json` 免密钥同步用户头像。

    特点：
    - 无需微信数据库密钥、不解密任何数据库、0 Hook。
    - 对比 `avatar_url` 实现增量跳过，未换头像时不发任何网络请求。
    - 不覆盖 `source == "manual"` 手动上传头像（除非 `force=True`）。
    """
    cpath = resolve_weflow_contacts_json(str(contacts_path or ""))
    if cpath is None or not cpath.is_file():
        return {"ok": False, "error": "未找到 AstrWeChat 联系人缓存（weflow/cache/contacts.json）"}

    try:
        raw_obj = json.loads(cpath.read_text(encoding="utf-8-sig", errors="replace"))
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"读取 contacts.json 失败：{exc}"}
    if not isinstance(raw_obj, dict):
        return {"ok": False, "error": "contacts.json 格式不是对象字典"}

    self_wxid = str(bot_wxid or "").strip() or _read_weflow_bot_wxid(cpath)
    avatar_dir.mkdir(parents=True, exist_ok=True)
    fetch_fn = fetcher or _download_avatar_bytes

    import time as _time

    now = int(_time.time())
    new_index = {str(k): dict(v) for k, v in (existing_index or {}).items()
                 if isinstance(v, dict)}

    total = 0
    updated = 0
    unchanged = 0
    skipped_manual = 0
    failed = 0
    to_fetch: list[tuple[str, str, str, str, bool]] = []  # (uid, username, disp, url, is_self)

    for username, info in raw_obj.items():
        uname = str(username or "").strip()
        if (not uname or "@chatroom" in uname
                or uname.startswith("gh_")
                or uname.lower() in _SKIP_SYSTEM_USERS
                or not isinstance(info, dict)):
            continue
        url = str(info.get("avatarUrl") or info.get("smallHeadUrl") or "").strip()
        if not url.startswith(("http://", "https://")):
            continue
        disp = str(info.get("displayName") or info.get("remark") or info.get("nickname") or "").strip()[:40]
        uid = str(wxid_to_int(uname))
        is_self = bool(self_wxid and uname == self_wxid)
        total += 1

        prev = new_index.get(uid) or {}
        if prev.get("source") == "manual" and not force:
            skipped_manual += 1
            if not prev.get("wxid"):
                prev["wxid"] = uname
            if not prev.get("name") and disp:
                prev["name"] = disp
            if is_self:
                prev["is_self"] = True
            new_index[uid] = prev
            continue

        prev_fn = pathlib.Path(str(prev.get("file") or "")).name
        if (not force and prev.get("avatar_url") == url
                and prev_fn and (avatar_dir / prev_fn).is_file()):
            unchanged += 1
            if disp and (not prev.get("name") or prev.get("name") == uname):
                prev["name"] = disp
            if not prev.get("wxid"):
                prev["wxid"] = uname
            if is_self:
                prev["is_self"] = True
            new_index[uid] = prev
            continue

        to_fetch.append((uid, uname, disp, url, is_self))

    def _run_fetch(item: tuple[str, str, str, str, bool]):
        uid, uname, disp, url, is_self = item
        return uid, uname, disp, url, is_self, fetch_fn(url)

    fetched_results = []
    if to_fetch:
        workers = min(6, len(to_fetch))
        if workers <= 1:
            fetched_results = [_run_fetch(to_fetch[0])]
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                fetched_results = list(pool.map(_run_fetch, to_fetch))

    for uid, uname, disp, url, is_self, raw in fetched_results:
        ext = detect_image_ext(raw or b"")
        if not raw or not ext:
            failed += 1
            continue
        sha1 = hashlib.sha1(raw).hexdigest()
        prev = new_index.get(uid) or {}
        fname = f"{uid}{ext}"
        target = avatar_dir / fname

        if prev.get("sha1") == sha1 and prev.get("file") == fname and target.is_file():
            unchanged += 1
            prev["avatar_url"] = url
            if disp and (not prev.get("name") or prev.get("name") == uname):
                prev["name"] = disp
            if not prev.get("wxid"):
                prev["wxid"] = uname
            if is_self:
                prev["is_self"] = True
            new_index[uid] = prev
            continue

        old_file = str(prev.get("file") or "")
        if old_file and old_file != fname:
            try:
                (avatar_dir / pathlib.Path(old_file).name).unlink(missing_ok=True)
            except OSError:
                pass

        target.write_bytes(raw)
        desc = prev.get("desc", "") if prev.get("desc_sha1") == sha1 else ""
        desc_sha1 = sha1 if desc else ""
        rec: dict[str, Any] = {
            "file": fname,
            "sha1": sha1,
            "name": disp or prev.get("name") or uname,
            "wxid": uname,
            "source": "weflow_cache",
            "avatar_url": url,
            "desc": desc,
            "desc_sha1": desc_sha1,
            "updated_at": now,
        }
        if is_self or prev.get("is_self"):
            rec["is_self"] = True
        new_index[uid] = rec
        updated += 1

    return {
        "ok": True,
        "mode": "weflow_cache",
        "source_path": str(cpath),
        "total": total,
        "updated": updated,
        "unchanged": unchanged,
        "skipped_manual": skipped_manual,
        "failed": failed,
        "index": new_index,
    }
