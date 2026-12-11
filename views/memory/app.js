// 群聊回复闸门管理页：状态 / 后台追踪 / 队列 / 长期记忆 / 预设
const bridge = window.AstrBotPluginView;
const $ = (id) => document.getElementById(id);

function readStore(key) {
  try { return localStorage.getItem(key) || ""; } catch { return ""; }
}
function writeStore(key, value) {
  try { localStorage.setItem(key, value); } catch { /* 忽略沙箱限制 */ }
}

const UMO_KEY = "reply_gate_umo";
const PREFS_KEY = "reply_gate_strip_prefs";

let memoryItems = [];
let globalNotes = [];
let sessionItems = [];
let currentUmo = readStore(UMO_KEY);
let traceTimer = null;
let stateTimer = null;
let stickBottom = true;
let lastStripData = {};

function toast(message) {
  const el = $("toast");
  if (!el) return;
  el.textContent = message;
  el.classList.add("show");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => el.classList.remove("show"), 1800);
}

function fail(message) {
  if ($("traceAt")) $("traceAt").textContent = message;
  toast(message);
}
window.addEventListener("error", (ev) => fail("脚本异常：" + (ev.message || "unknown")));

function withTimeout(promise, ms, label) {
  return Promise.race([
    promise,
    new Promise((_, reject) => setTimeout(() => reject(new Error(label + " 超时")), ms)),
  ]);
}
const apiGet = (name, params) => withTimeout(bridge.apiGet(name, params), 8000, name);
const apiPost = (name, body) => withTimeout(bridge.apiPost(name, body), 15000, name);

function fmtUptime(sec) {
  const s = Math.max(0, Number(sec) || 0);
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  if (h > 0) return `${h}h ${m}m`;
  if (m > 0) return `${m}m ${s % 60}s`;
  return `${s}s`;
}

// ---------------- 状态卡片
const STATUS_CARDS = [
  ["session", "当前会话", (s) => s.umo_label || "-"],
  ["enabled", "闸门开关", (s) => (s.enabled === false ? "已暂停" : "开启")],
  ["mode", "触发模式", (s) => (s.ai ? "AI 语境判断" : "常规概率")],
  ["ch_state", "会话状态", (s) => s.ch_state || (s.busy ? "生成中" : "空闲")],
  ["pending", "缓冲待发", (s) => `${s.pending || 0} 条`],
  ["since_reply", "未回消息", (s) => `${s.since_reply || 0} 条`],
  ["rounds", "对话轮次", (s) => `${s.rounds || 0} 轮`],
  ["queue", "队列", (s) => `${s.queue || 0}/${s.queue_max || 0}`],
  ["inflight", "并发", (s) => String(s.inflight || 0)],
  ["active_left", "活跃剩余", (s) => `${s.active_left || 0}s`],
  ["last_reply_ago", "上次回复", (s) => (s.last_reply_ago >= 0 ? `${s.last_reply_ago}s 前` : "-")],
  ["ai_rate", "抽样 / 概率", (s) => (s.ai ? `抽样 ${Number(s.ai_sample ?? 1).toFixed(2)}` : `概率 ${Number(s.prob ?? 0).toFixed(2)}`)],
  ["memory", "记忆进度", (s) => `${s.memory_since ?? s.memory ?? 0}/${s.memory_every || 0}`],
  ["global_notes", "全局记忆", (s) => `${s.global_notes || 0} 条`],
  ["split", "分段", (s) => s.split_mode || "-"],
  ["image_gate", "图片策略", (s) => s.image_mode || "-"],
  ["search", "联网", (s) => s.search || "-"],
  ["image_gen", "AI 生图", (s) => s.image_gen || "-"],
  ["image_jobs", "生图任务", (s) => String(s.image_jobs || 0)],
  ["templates", "表情模板", (s) => `${s.templates || 0} 个`],
  ["members", "已知成员", (s) => `${s.members || 0} 人`],
  ["avatars", "用户头像", (s) => `${s.avatars || 0} 个`],
  ["sessions_count", "活跃会话", (s) => `${s.sessions_count || 0} 个`],
  ["provider", "回复模型", (s) => s.provider || "-"],
  ["preset", "生效预设", (s) => s.preset || "配置面板"],
  ["bot_names", "机器人昵称", (s) => s.bot_names || "-"],
  ["uptime", "运行时长", (s) => fmtUptime(s.uptime)],
  ["last_error", "最近错误", (s) => s.last_error || ""],
];
const DEFAULT_KEYS = [
  "session", "ch_state", "queue", "pending", "active_left", "last_reply_ago",
  "memory", "global_notes", "split", "image_gate", "search", "last_error",
];
let prefs = { cols: 0, keys: DEFAULT_KEYS.slice() };

function loadPrefs() {
  try {
    const raw = readStore(PREFS_KEY);
    if (!raw) return;
    const p = JSON.parse(raw);
    if (Array.isArray(p.keys)) {
      prefs.keys = p.keys.filter((k) => STATUS_CARDS.some((c) => c[0] === k));
    }
    if ([0, 2, 3, 4, 5, 6].includes(Number(p.cols))) prefs.cols = Number(p.cols);
  } catch { /* ignore */ }
}
const savePrefs = () => writeStore(PREFS_KEY, JSON.stringify(prefs));

function updatePrefsSummary() {
  if ($("prefsSummary")) {
    $("prefsSummary").textContent = `（已选 ${prefs.keys.length} / ${STATUS_CARDS.length} 项）`;
  }
}

function buildPrefs() {
  const box = $("prefsChecks");
  if (!box) return;
  box.innerHTML = "";
  for (const [key, label] of STATUS_CARDS) {
    const wrap = document.createElement("label");
    const cb = document.createElement("input");
    cb.type = "checkbox";
    cb.checked = prefs.keys.includes(key);
    cb.addEventListener("change", () => {
      if (cb.checked) { if (!prefs.keys.includes(key)) prefs.keys.push(key); }
      else { prefs.keys = prefs.keys.filter((k) => k !== key); }
      savePrefs();
      updatePrefsSummary();
      renderStrip(lastStripData);
    });
    wrap.append(cb, document.createTextNode(label));
    box.append(wrap);
  }
  if ($("colsSel")) $("colsSel").value = String(prefs.cols);
  updatePrefsSummary();
}

function renderStrip(st) {
  lastStripData = st || {};
  if ($("verPill") && st.version) $("verPill").textContent = "v" + st.version;
  if ($("modePill")) {
    const mode = st.ai ? "AI 语境判断" : "常规概率模式";
    $("modePill").textContent = st.enabled === false ? `${mode}（已暂停）` : mode;
    $("modePill").className = "pill " + (st.enabled === false ? "" : "ok");
  }
  const host = $("strip");
  host.className = "strip" + (prefs.cols > 0 ? " grid" + prefs.cols : "");
  host.innerHTML = "";
  for (const [key, label, fn] of STATUS_CARDS) {
    if (!prefs.keys.includes(key)) continue;
    if (key === "last_error" && !st.last_error) continue;
    const card = document.createElement("div");
    card.className = "card" + (key === "last_error" ? " err" : "");
    const k = document.createElement("div");
    k.className = "k";
    k.textContent = label;
    const v = document.createElement("div");
    v.className = "v";
    v.textContent = fn(st || {});
    v.title = v.textContent;
    card.append(k, v);
    host.append(card);
  }
}

// ---------------- Tabs
document.querySelectorAll(".tab").forEach((tab) => {
  tab.addEventListener("click", () => {
    document.querySelectorAll(".tab").forEach((t) => t.classList.remove("active"));
    document.querySelectorAll(".panel").forEach((p) => p.classList.remove("active"));
    tab.classList.add("active");
    const name = tab.dataset.panel;
    const panel = document.getElementById("panel-" + name);
    if (panel) panel.classList.add("active");
    stopTimers();
    stopDbgTimer();
    if (name === "trace") { loadSessions(); loadState(); loadTrace(); startTimers(); }
    if (name === "debug") { loadSessions(); dbgPopulateSessions(); loadDebug(true); startDbgTimer(); }
    if (name === "queue") loadQueue();
    if (name === "memory") { loadGlobalNotes(); loadMemory(); }
    if (name === "avatars") loadAvatars();
    if (name === "presets") loadPresets();
  });
});

// ---------------- 会话与状态
async function loadState() {
  try {
    const st = await apiGet("status", currentUmo ? { umo: currentUmo } : {});
    renderStrip(st);
    ensureSessionOption(st);
  } catch { /* 静默 */ }
}

function ensureSessionOption(st) {
  const sel = $("sessionSel");
  if (!sel || sel.options.length || !st || !st.umo) return;
  const opt = document.createElement("option");
  opt.value = st.umo;
  opt.textContent = st.umo_label || st.umo;
  sel.append(opt);
  sel.value = st.umo;
  if (!currentUmo) {
    currentUmo = st.umo;
    writeStore(UMO_KEY, st.umo);
  }
}

async function loadSessions() {
  try {
    const data = await apiGet("sessions");
    sessionItems = data.items || [];
    const sel = $("sessionSel");
    if (!sel) return;
    sel.innerHTML = "";
    if (!sessionItems.length) {
      const opt = document.createElement("option");
      opt.value = "";
      opt.textContent = "暂无会话（请先在配置面板添加白名单）";
      sel.append(opt);
      currentUmo = "";
      return;
    }
    for (const it of sessionItems) {
      const opt = document.createElement("option");
      opt.value = it.umo;
      opt.title = it.umo;
      const kindTag = /group/i.test(it.umo) ? "群" : /friend/i.test(it.umo) ? "私聊" : "";
      const tags = [
        it.group_name ? kindTag : "",
        it.whitelist ? "白名单" : "",
        it.memory ? "有记忆" : "",
        it.rounds ? `${it.rounds} 轮` : "",
      ].filter(Boolean);
      opt.textContent = it.label + (tags.length ? ` · ${tags.join(" / ")}` : "");
      sel.append(opt);
    }
    if (!sessionItems.some((x) => x.umo === currentUmo)) {
      currentUmo = data.default || sessionItems[0].umo;
    }
    sel.value = currentUmo;
    writeStore(UMO_KEY, currentUmo);
    dbgPopulateSessions();
  } catch (error) {
    toast("会话列表加载失败：" + (error.message || error));
  }
}

// ---------------- 时间线
function makeMsgLine(m, roundsField) {
  const line = document.createElement("div");
  line.className = "msg";
  const who = document.createElement("span");
  who.className = "who";
  who.textContent = m.name + (m.admin ? " · 管理员" : "");
  const meta = document.createElement("span");
  meta.className = "tag";
  meta.textContent = `#${m.id} [${m.kind}]`;
  const body = document.createElement("span");
  body.className = "body";
  body.textContent = m.text;
  line.append(who, meta, body);
  const packed = m[roundsField];
  if (packed && packed.length) {
    const pk = document.createElement("span");
    pk.className = "tag";
    pk.textContent = "→ 轮次 " + packed.join(",");
    line.append(pk);
  }
  return line;
}

function renderRound(r) {
  const box = document.createElement("div");
  box.className = "round";

  const head = document.createElement("div");
  head.className = "round-head";
  const idx = document.createElement("span");
  idx.className = "idx";
  idx.textContent = `第 ${r.index} 轮`;
  const tm = document.createElement("span");
  tm.className = "meta";
  tm.textContent = new Date(r.at * 1000).toLocaleTimeString();
  head.append(idx, tm);
  if (r.reply_to && r.reply_to.name) {
    const rt = document.createElement("span");
    rt.className = "meta";
    rt.textContent = `回应 #${r.reply_to.id || "?"} ${r.reply_to.name}`;
    head.append(rt);
  }
  if (r.at_uid) {
    const at = document.createElement("span");
    at.className = "chip hi";
    at.textContent = "@" + r.at_uid;
    head.append(at);
  }
  box.append(head);

  for (const m of r.messages || []) box.append(makeMsgLine(m, "packed_in"));

  const parts = r.parts || [];
  parts.forEach((p, i) => {
    const line = document.createElement("div");
    line.className = "msg bot";
    const who = document.createElement("span");
    who.className = "who";
    who.textContent = parts.length > 1 ? `回复 ${i + 1}/${parts.length}` : "回复";
    const body = document.createElement("span");
    body.className = "body";
    body.textContent = p;
    line.append(who, body);
    box.append(line);
  });

  const st = r.status || {};
  const chips = [
    [st.judge && st.judge !== "跳过", `判断 ${st.judge || "-"}`],
    [st.hard, "点名"],
    [Boolean(st.burst), "保底"],
    [st.active, "活跃"],
    [st.images > 0, `图 ${st.images || 0}/${st.gate || "-"}`],
    [Boolean(st.search), st.search ? `检索 ${st.search}` : ""],
    [st.memory, "记忆"],
  ].filter(([, text]) => Boolean(text));

  if (chips.length) {
    const foot = document.createElement("div");
    foot.className = "st-tags";
    for (const [hi, text] of chips) {
      const span = document.createElement("span");
      span.className = "chip" + (hi ? " hi" : "");
      span.textContent = text;
      foot.append(span);
    }
    box.append(foot);
  }
  return box;
}

function renderStandalone(m) {
  const box = document.createElement("div");
  box.className = "round";
  box.append(makeMsgLine(m, "rounds"));
  return box;
}

async function loadTrace() {
  try {
    const data = await apiGet("rounds", currentUmo ? { umo: currentUmo } : {});
    const host = $("timeline");
    const items = [];
    for (const r of data.rounds || []) {
      const first = r.messages && r.messages[0];
      items.push({ at: first ? first.at || r.at : r.at, kind: "round", data: r });
    }
    for (const m of data.standalone || []) items.push({ at: m.at, kind: "msg", data: m });
    items.sort((a, b) => a.at - b.at);

    host.innerHTML = "";
    if (!items.length) host.innerHTML = '<div class="empty">暂无对话记录</div>';
    for (const it of items) {
      host.append(it.kind === "round" ? renderRound(it.data) : renderStandalone(it.data));
    }
    if (stickBottom) host.scrollTop = host.scrollHeight;
    $("traceAt").textContent = "更新于 " + new Date().toLocaleTimeString();
  } catch (error) {
    if ($("traceAt")) $("traceAt").textContent = "加载失败：" + (error.message || error);
  }
}

function startTimers() {
  stopTimers();
  if (!$("autoTrace").checked) return;
  traceTimer = setInterval(loadTrace, 3000);
  stateTimer = setInterval(loadState, 1500);
}
function stopTimers() {
  if (traceTimer) { clearInterval(traceTimer); traceTimer = null; }
  if (stateTimer) { clearInterval(stateTimer); stateTimer = null; }
}

async function renameCurrentSession() {
  if (!currentUmo) return toast("请先选择一个会话");
  const item = sessionItems.find((x) => x.umo === currentUmo);
  const oldName = (item && item.group_name) || "";
  const input = prompt(
    `为会话设置显示名称（留空则恢复默认）：\n${currentUmo}`,
    oldName
  );
  if (input === null) return;
  try {
    const r = await apiPost("session/rename", { umo: currentUmo, name: input.trim() });
    toast(r.name ? `已设为「${r.name}」` : "已恢复默认显示");
    await loadSessions();
    loadState();
  } catch (error) {
    toast("改名失败：" + (error.message || error));
  }
}

// ---------------- 队列
async function loadQueue() {
  try {
    const data = await apiGet("queue");
    const rows = $("queueRows");
    rows.innerHTML = "";
    const list = data.items || [];
    $("queueEmpty").hidden = list.length > 0;
    $("queueInfo").textContent = `当前 ${data.total} / ${data.max} 条`;
    for (const r of list) {
      const tr = document.createElement("tr");
      const sessLabel = r.umo_label || r.umo.split(":").slice(-1)[0];
      const cells = [
        [`#${r.id}`, ""],
        [sessLabel, r.umo || ""],
        [r.sender, ""],
        [(r.preview || "").slice(0, 28), r.preview || ""],
        [`${r.age}s`, ""],
      ];
      for (const [text, tip] of cells) {
        const td = document.createElement("td");
        td.textContent = text;
        if (tip) td.title = tip;
        tr.append(td);
      }
      rows.append(tr);
    }
  } catch (error) {
    toast("队列加载失败：" + (error.message || error));
  }
}

async function clearQueue() {
  if (!confirm("确认清空整个未回复队列？")) return;
  try {
    const r = await apiPost("queue/clear", {});
    toast(`已清空 ${r.removed || 0} 条`);
    await loadQueue();
  } catch (error) {
    toast("清空失败：" + (error.message || error));
  }
}

// ---------------- 全局永久记忆
function renderGlobalNotes() {
  const host = $("globalNoteList");
  if (!host) return;
  host.innerHTML = "";
  if ($("globalNotesCount")) {
    $("globalNotesCount").textContent = `${globalNotes.length}/30 条`;
  }
  if (!globalNotes.length) {
    host.innerHTML = '<div class="meta" style="padding:4px 2px;">暂无全局永久记忆，可在下方添加，或在群里发 <code>/gate 记住 内容</code>。</div>';
    return;
  }
  globalNotes.forEach((text, idx) => {
    const row = document.createElement("div");
    row.className = "note-row";
    const num = document.createElement("span");
    num.className = "note-idx";
    num.textContent = `${idx + 1}.`;
    const inp = document.createElement("input");
    inp.type = "text";
    inp.value = text;
    inp.maxLength = 200;
    inp.addEventListener("input", () => { globalNotes[idx] = inp.value; });
    const del = document.createElement("button");
    del.className = "ghost danger sm";
    del.type = "button";
    del.textContent = "删除";
    del.addEventListener("click", () => {
      globalNotes.splice(idx, 1);
      renderGlobalNotes();
    });
    row.append(num, inp, del);
    host.append(row);
  });
}

async function loadGlobalNotes() {
  try {
    const data = await apiGet("memory/global");
    globalNotes = Array.isArray(data.items) ? data.items.slice() : [];
    renderGlobalNotes();
  } catch (error) {
    toast("全局记忆加载失败：" + (error.message || error));
  }
}

function addGlobalNoteItem() {
  const inp = $("newGlobalNote");
  const text = (inp ? inp.value : "").trim();
  if (!text) return toast("请先输入要记住的内容");
  if (globalNotes.length >= 30) return toast("最多保存 30 条全局记忆");
  globalNotes.push(text.slice(0, 200));
  inp.value = "";
  renderGlobalNotes();
}

async function saveGlobalNotes() {
  const pending = ($("newGlobalNote") ? $("newGlobalNote").value : "").trim();
  if (pending && globalNotes.length < 30) {
    globalNotes.push(pending.slice(0, 200));
    $("newGlobalNote").value = "";
  }
  const clean = globalNotes.map((s) => String(s || "").trim()).filter(Boolean);
  try {
    const r = await apiPost("memory/global/save", { items: clean });
    globalNotes = Array.isArray(r.items) ? r.items.slice() : clean;
    renderGlobalNotes();
    toast(`全局永久记忆已保存（${globalNotes.length} 条）`);
    loadState();
  } catch (error) {
    toast("保存失败：" + (error.message || error));
  }
}

// ---------------- 长期记忆
function renderMemory() {
  const sel = $("umo");
  sel.innerHTML = "";
  if (!memoryItems.length) {
    const opt = document.createElement("option");
    opt.value = "";
    opt.textContent = "暂无长期记忆";
    sel.append(opt);
    $("editor").value = "";
    $("updated").textContent = "";
    $("memStats").hidden = true;
    return;
  }
  for (const item of memoryItems) {
    const opt = document.createElement("option");
    opt.value = item.umo;
    opt.title = item.umo;
    opt.textContent = `${item.umo_label || item.umo} (${item.members}人 / ${item.topics}话题)`;
    sel.append(opt);
  }
  sel.value = currentUmo && memoryItems.some((x) => x.umo === currentUmo)
    ? currentUmo : memoryItems[0].umo;
  loadMemorySelected();
}

function loadMemorySelected() {
  const item = memoryItems.find((x) => x.umo === $("umo").value);
  $("editor").value = item ? JSON.stringify(item.data, null, 2) : "";
  $("updated").textContent = item ? "更新于 " + new Date(item.updated_at * 1000).toLocaleString() : "";
  if (item && item.data) {
    const m = (item.data.members || []).length;
    const t = (item.data.topics || []).length;
    const f = (item.data.facts || []).length;
    $("memStats").textContent = `${m} 成员 · ${t} 话题 · ${f} 事实`;
    $("memStats").hidden = false;
  } else {
    $("memStats").hidden = true;
  }
}

async function loadMemory() {
  try {
    const data = await apiGet("memory/list");
    memoryItems = data.items || [];
    renderMemory();
  } catch (error) {
    toast("记忆加载失败：" + (error.message || error));
  }
}

function formatMemoryJson() {
  const raw = $("editor").value.trim();
  if (!raw) return;
  try {
    $("editor").value = JSON.stringify(JSON.parse(raw), null, 2);
    toast("已格式化");
  } catch (error) {
    toast("JSON 格式错误：" + error.message);
  }
}

async function saveMemory() {
  const umo = $("umo").value;
  if (!umo) return toast("没有可保存的会话");
  let parsed;
  try { parsed = JSON.parse($("editor").value); }
  catch (error) { return toast("JSON 格式错误：" + error.message); }
  try {
    await apiPost("memory/save", { umo, data: parsed });
    toast("记忆已保存");
    await loadMemory();
  } catch (error) { toast("保存失败：" + (error.message || error)); }
}

async function clearMemory() {
  const umo = $("umo").value;
  if (!umo || !confirm(`确认清空 ${umo} 的长期记忆？`)) return;
  try {
    await apiPost("memory/clear", { umo });
    toast("记忆已清空");
    await loadMemory();
  } catch (error) { toast("清空失败：" + (error.message || error)); }
}

// ---------------- 预设
function renderPresets(data) {
  const rows = $("rows");
  rows.innerHTML = "";
  const items = data.items || [];
  $("empty").hidden = items.length > 0;
  $("current").textContent = data.current
    ? `当前生效预设：${data.current}（白名单仍以配置面板为准）`
    : "当前配置来源：配置面板默认值";
  $("resetPreset").hidden = !data.current;

  for (const item of items) {
    const tr = document.createElement("tr");
    if (item.current) tr.className = "current";
    const nameCell = document.createElement("td");
    nameCell.textContent = item.name;
    if (item.current) {
      const badge = document.createElement("span");
      badge.className = "pill primary";
      badge.style.marginLeft = "8px";
      badge.textContent = "生效中";
      nameCell.append(badge);
    }
    const timeCell = document.createElement("td");
    timeCell.className = "meta";
    timeCell.textContent = new Date(item.updated_at * 1000).toLocaleString();
    const ops = document.createElement("td");
    const load = document.createElement("button");
    load.className = "sm";
    load.textContent = "加载";
    load.style.marginRight = "6px";
    load.addEventListener("click", () => presetAct("preset/load", item.name, `已切换到「${item.name}」`));
    const del = document.createElement("button");
    del.className = "ghost danger sm";
    del.textContent = "删除";
    del.addEventListener("click", () => {
      if (confirm(`确认删除预设「${item.name}」？`)) {
        presetAct("preset/del", item.name, `已删除「${item.name}」`);
      }
    });
    ops.append(load, del);
    tr.append(nameCell, timeCell, ops);
    rows.append(tr);
  }
}

async function loadPresets() {
  try { renderPresets(await apiGet("preset/list")); }
  catch (error) { toast("预设加载失败：" + (error.message || error)); }
}

async function presetAct(endpoint, name, okText) {
  try {
    await apiPost(endpoint, name ? { name } : {});
    toast(okText);
    await loadPresets();
    loadState();
  } catch (error) { toast("操作失败：" + (error.message || error)); }
}

async function savePreset() {
  const name = $("name").value.trim();
  if (!name) return toast("请输入预设名称");
  await presetAct("preset/save", name, `已保存预设「${name}」`);
  $("name").value = "";
}

async function exportPreset() {
  try {
    const data = await apiGet("preset/export", {});
    const blob = new Blob([JSON.stringify(data.data, null, 2)], { type: "application/json" });
    const link = document.createElement("a");
    link.href = URL.createObjectURL(blob);
    link.download = (data.name || "preset") + ".json";
    link.click();
    URL.revokeObjectURL(link.href);
    toast("已导出（已自动脱敏 API Key）");
  } catch (error) { toast("导出失败：" + (error.message || error)); }
}

async function importPreset(file) {
  try {
    const data = JSON.parse(await file.text());
    const name = (file.name || "导入预设").replace(/\.json$/i, "");
    await apiPost("preset/import", { name, data });
    toast(`已导入预设「${name}」`);
    await loadPresets();
  } catch (error) { toast("导入失败：" + (error.message || error)); }
}

// ---------------- 后台追踪
const DBG_KINDS = ["llm", "image", "pipe"];
let dbgRev = 0;
let dbgTimer = null;
let dbgBusy = false;
let dbgCache = [];
const dbgStick = { llm: true, image: true, pipe: true };
const dbgOpen = new Set();

function dbgFmtMs(rec) {
  if (rec.status === "run") return "…";
  const ms = Number(rec.elapsed) || 0;
  return ms >= 1000 ? (ms / 1000).toFixed(1) + "s" : ms + "ms";
}

function makeFieldBlock(label, text, extraClass = "") {
  const wrap = document.createElement("div");
  const head = document.createElement("div");
  head.className = "dbg-f-head";
  const k = document.createElement("span");
  k.className = "dbg-k";
  k.textContent = label;
  const copy = document.createElement("button");
  copy.className = "ghost sm";
  copy.textContent = "复制";
  copy.addEventListener("click", (e) => {
    e.stopPropagation();
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(() => toast("已复制")).catch(() => toast("复制受限"));
    }
  });
  head.append(k, copy);
  const v = document.createElement("pre");
  v.className = "dbg-v" + (extraClass ? " " + extraClass : "");
  v.textContent = text;
  wrap.append(head, v);
  return wrap;
}

function dbgFillBody(box, rec) {
  if (box.dataset.filled) return;
  box.dataset.filled = "1";
  const body = document.createElement("div");
  body.className = "dbg-body";
  if (rec.umo_label) {
    const umo = document.createElement("div");
    umo.className = "meta";
    umo.textContent = "会话：" + rec.umo_label;
    body.append(umo);
  }
  for (const f of rec.fields || []) {
    if (!f.v) continue;
    body.append(makeFieldBlock(f.k, f.v));
  }
  if (rec.text) {
    body.append(makeFieldBlock("输出", rec.text, "out" + (rec.status === "err" ? " err" : "")));
  }
  box.append(body);
}

function dbgItem(rec) {
  const box = document.createElement("details");
  box.className = "dbg-item";
  box.open = dbgOpen.has(rec.id);
  box.addEventListener("toggle", () => {
    if (box.open) { dbgOpen.add(rec.id); dbgFillBody(box, rec); }
    else { dbgOpen.delete(rec.id); }
  });

  const sum = document.createElement("summary");
  const dot = document.createElement("span");
  dot.className = "dot " + (rec.status || "ok");
  const time = document.createElement("span");
  time.className = "dbg-time";
  time.textContent = new Date((rec.at || 0) * 1000).toLocaleTimeString();
  const name = document.createElement("span");
  name.className = "dbg-name";
  name.textContent = rec.title || "?";
  const sub = document.createElement("span");
  sub.className = "dbg-sub";
  const preview = (rec.text || (rec.fields && rec.fields[0] && rec.fields[0].v) || "")
    .replace(/\s+/g, " ").trim();
  sub.textContent = preview.slice(0, 48);
  sub.title = rec.umo_label || rec.umo || "";
  const ms = document.createElement("span");
  ms.className = "dbg-ms";
  ms.textContent = dbgFmtMs(rec);
  sum.append(dot, time, name, sub, ms);
  box.append(sum);
  if (box.open) dbgFillBody(box, rec);
  return box;
}

function dbgPopulateSessions() {
  const sel = $("dbgSel");
  if (!sel) return;
  const keep = sel.value;
  sel.innerHTML = "";
  const all = document.createElement("option");
  all.value = "";
  all.textContent = "全部会话";
  sel.append(all);
  for (const it of sessionItems) {
    const opt = document.createElement("option");
    opt.value = it.umo;
    opt.textContent = it.label || it.umo;
    sel.append(opt);
  }
  sel.value = keep && [...sel.options].some((o) => o.value === keep) ? keep : "";
}

function renderDebugItems(allItems) {
  const kw = ($("dbgSearch") ? $("dbgSearch").value : "").trim().toLowerCase();
  const filtered = kw
    ? allItems.filter((r) =>
        (r.title || "").toLowerCase().includes(kw) ||
        (r.text || "").toLowerCase().includes(kw) ||
        (r.fields || []).some((f) => (f.v || "").toLowerCase().includes(kw)))
    : allItems;

  const alive = new Set();
  for (const kind of DBG_KINDS) {
    const host = $("dbgList-" + kind);
    if (!host) continue;
    const items = filtered.filter((r) => r.kind === kind);
    const prevTop = host.scrollTop;
    host.innerHTML = "";
    if (!items.length) host.innerHTML = '<div class="empty">暂无记录</div>';
    for (const r of items) {
      alive.add(r.id);
      host.append(dbgItem(r));
    }
    if ($("dbgCount-" + kind)) $("dbgCount-" + kind).textContent = `${items.length} 条`;
    host.scrollTop = dbgStick[kind] ? host.scrollHeight : prevTop;
  }
  for (const id of [...dbgOpen]) if (!alive.has(id)) dbgOpen.delete(id);
}

async function loadDebug(force) {
  if (dbgBusy) return;
  dbgBusy = true;
  try {
    const params = { limit: 80 };
    const umo = $("dbgSel").value;
    if (umo) params.umo = umo;
    if (!force && dbgRev) params.rev = dbgRev;
    const data = await apiGet("trace", params);
    if (data.changed === false) return;
    dbgRev = data.rev || 0;
    dbgCache = data.items || [];
    renderDebugItems(dbgCache);
    $("dbgAt").textContent = "更新于 " + new Date().toLocaleTimeString();
  } catch (error) {
    if ($("dbgAt")) $("dbgAt").textContent = "加载失败：" + (error.message || error);
  } finally {
    dbgBusy = false;
  }
}

function startDbgTimer() {
  stopDbgTimer();
  if (!$("dbgAuto") || !$("dbgAuto").checked) return;
  dbgTimer = setInterval(() => loadDebug(false), 2000);
}
function stopDbgTimer() {
  if (dbgTimer) { clearInterval(dbgTimer); dbgTimer = null; }
}

async function clearDebug() {
  try {
    const r = await apiPost("trace/clear", {});
    dbgOpen.clear();
    dbgRev = 0;
    dbgCache = [];
    renderDebugItems([]);
    toast(`已清空 ${r.removed || 0} 条记录`);
  } catch (error) {
    toast("清空失败：" + (error.message || error));
  }
}

// ---------------- 用户头像
let avatarItems = [];
let avatarUploadTarget = null;

function readImageAsDataUrl(file) {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(String(reader.result || ""));
    reader.onerror = () => reject(new Error("读取图片失败"));
    reader.readAsDataURL(file);
  });
}

function sourceBadge(src) {
  if (src === "manual") return ["手动覆盖", "primary"];
  if (src === "weflow_cache") return ["AstrWeChat 缓存", "ok"];
  if (src === "wechat_db") return ["微信库同步", "ok"];
  if (src === "qq") return ["QQ头像", ""];
  return ["未绑定", ""];
}

function renderAvatars() {
  const grid = $("avGrid");
  const empty = $("avEmpty");
  if (!grid) return;
  const kw = ($("avSearch") ? $("avSearch").value : "").trim().toLowerCase();
  const onlyBound = Boolean($("avOnlyBound") && $("avOnlyBound").checked);
  const list = avatarItems.filter((it) => {
    if (onlyBound && !it.has_avatar) return false;
    if (!kw) return true;
    return (
      (it.name || "").toLowerCase().includes(kw) ||
      (it.uid || "").toLowerCase().includes(kw) ||
      (it.wxid || "").toLowerCase().includes(kw) ||
      (it.desc || "").toLowerCase().includes(kw)
    );
  });
  if ($("avCount")) {
    const bound = avatarItems.filter((x) => x.has_avatar).length;
    $("avCount").textContent = `显示 ${list.length} / 共 ${avatarItems.length} 人（已有头像 ${bound}）`;
  }
  grid.innerHTML = "";
  if (empty) empty.hidden = list.length > 0;

  for (const it of list) {
    const card = document.createElement("div");
    card.className = "av-card";

    const top = document.createElement("div");
    top.className = "av-top";
    if (it.has_avatar) {
      const img = document.createElement("img");
      img.className = "av-img";
      img.alt = it.name || it.uid;
      if (it.data_url) {
        img.src = it.data_url;
      } else {
        apiGet("avatars/image", { uid: it.uid }).then((r) => {
          if (r && r.data_url) img.src = r.data_url;
        }).catch(() => {});
      }
      top.append(img);
    } else {
      const ph = document.createElement("div");
      ph.className = "av-img";
      ph.textContent = (it.name || it.uid || "?").slice(0, 1).toUpperCase();
      top.append(ph);
    }

    const info = document.createElement("div");
    info.className = "av-info";
    const nm = document.createElement("div");
    nm.className = "av-name";
    nm.textContent = it.name || it.uid;
    nm.title = it.name || it.uid;
    const sub = document.createElement("div");
    sub.className = "av-sub";
    sub.textContent = `ID: ${it.uid}` + (it.wxid ? ` · ${it.wxid}` : "");
    sub.title = sub.textContent;
    info.append(nm, sub);

    const [bText, bCls] = sourceBadge(it.source);
    const pill = document.createElement("span");
    pill.className = "pill" + (bCls ? " " + bCls : "");
    pill.textContent = it.is_self ? `机器人自己 · ${bText}` : bText;
    top.append(info, pill);

    const descInput = document.createElement("input");
    descInput.type = "text";
    descInput.className = "av-desc";
    descInput.placeholder = "一句话头像印象（可手动编辑，留空看图后自动生成）";
    descInput.value = it.desc || "";

    const actions = document.createElement("div");
    actions.className = "av-actions";
    const upBtn = document.createElement("button");
    upBtn.className = "ghost sm";
    upBtn.type = "button";
    upBtn.textContent = it.has_avatar ? "更换头像" : "上传头像";
    upBtn.addEventListener("click", () => {
      avatarUploadTarget = { uid: it.uid, name: it.name || it.uid, desc: descInput.value.trim() };
      $("avFileInput").click();
    });
    const saveBtn = document.createElement("button");
    saveBtn.className = "ghost sm";
    saveBtn.type = "button";
    saveBtn.textContent = "保存备注";
    saveBtn.disabled = !it.has_avatar;
    saveBtn.addEventListener("click", async () => {
      try {
        await apiPost("avatars/update", { uid: it.uid, name: it.name, desc: descInput.value.trim() });
        it.desc = descInput.value.trim();
        toast("已保存头像印象");
      } catch (e) { toast("保存失败：" + (e.message || e)); }
    });
    actions.append(upBtn, saveBtn);
    if (it.has_avatar) {
      const delBtn = document.createElement("button");
      delBtn.className = "ghost danger sm";
      delBtn.type = "button";
      delBtn.textContent = "删除";
      delBtn.addEventListener("click", async () => {
        try {
          await apiPost("avatars/delete", { uid: it.uid });
          toast("已删除头像");
          await loadAvatars();
        } catch (e) { toast("删除失败：" + (e.message || e)); }
      });
      actions.append(delBtn);
    }

    card.append(top, descInput, actions);
    grid.append(card);
  }
}

async function loadAvatars() {
  try {
    const data = await apiGet("avatars/list");
    avatarItems = data.items || [];
    const modeLabel = data.avatar_mode === "always_desc" ? "平时附印象 + 按需传原图" : "智能门控按需传原图";
    const syncText = data.sync_mode === "weflow_cache"
      ? `AstrWeChat 缓存免密钥同步：已就绪（每 ${data.sync_minutes || 0} 分钟）`
      : data.sync_ready
        ? `微信离线库同步：已就绪（每 ${data.sync_minutes || 0} 分钟）`
        : "微信旁路同步：未检测到 AstrWeChat 缓存，可在 ④c 配置目录与密钥或直接手动上传";
    if ($("avBanner")) {
      $("avBanner").textContent = `头像识别：${data.avatar_enabled ? "开启" : "关闭"}（${modeLabel}） · ${syncText}`;
    }
    renderAvatars();
  } catch (e) {
    if ($("avBanner")) $("avBanner").textContent = "加载头像列表失败：" + (e.message || e);
  }
}

async function syncWechatAvatars() {
  try {
    toast("正在离线同步微信头像库…");
    const r = await withTimeout(bridge.apiPost("avatars/sync", { force: false }), 30000, "avatars/sync");
    toast(`同步完成：共 ${r.total || 0} 个，更新 ${r.updated || 0} 个`);
    await loadAvatars();
  } catch (e) {
    toast("同步失败：" + (e.message || e));
  }
}

// ---------------- 事件绑定
$("refreshTrace").addEventListener("click", () => { loadState(); loadTrace(); });
$("sessionSel").addEventListener("change", () => {
  currentUmo = $("sessionSel").value || "";
  writeStore(UMO_KEY, currentUmo);
  loadState();
  loadTrace();
});
$("refreshSessions").addEventListener("click", loadSessions);
$("renameSession").addEventListener("click", renameCurrentSession);
$("timeline").addEventListener("scroll", () => {
  const el = $("timeline");
  stickBottom = (el.scrollHeight - el.scrollTop - el.clientHeight) < 48;
});
$("colsSel").addEventListener("change", () => {
  prefs.cols = Number($("colsSel").value);
  savePrefs();
  renderStrip(lastStripData);
});
$("prefsAll").addEventListener("click", () => {
  prefs.keys = STATUS_CARDS.map((c) => c[0]);
  savePrefs();
  buildPrefs();
  renderStrip(lastStripData);
});
$("prefsDefault").addEventListener("click", () => {
  prefs.cols = 0;
  prefs.keys = DEFAULT_KEYS.slice();
  savePrefs();
  buildPrefs();
  renderStrip(lastStripData);
});
$("autoTrace").addEventListener("change", startTimers);
$("refreshQueue").addEventListener("click", loadQueue);
$("clearQueue").addEventListener("click", clearQueue);
$("reloadGlobal").addEventListener("click", loadGlobalNotes);
$("addGlobalNote").addEventListener("click", addGlobalNoteItem);
$("newGlobalNote").addEventListener("keydown", (ev) => {
  if (ev.key === "Enter") { ev.preventDefault(); addGlobalNoteItem(); }
});
$("saveGlobalNotes").addEventListener("click", saveGlobalNotes);
$("umo").addEventListener("change", loadMemorySelected);
$("save").addEventListener("click", saveMemory);
$("formatMem").addEventListener("click", formatMemoryJson);
$("reload").addEventListener("click", loadMemory);
$("clear").addEventListener("click", clearMemory);
$("savePreset").addEventListener("click", savePreset);
$("resetPreset").addEventListener("click", () =>
  presetAct("preset/reset", "", "已恢复为配置面板默认配置"));
$("exportPreset").addEventListener("click", exportPreset);
$("importPreset").addEventListener("click", () => $("importFile").click());
$("importFile").addEventListener("change", (ev) => {
  const file = ev.target.files && ev.target.files[0];
  if (file) importPreset(file);
  ev.target.value = "";
});
$("refreshPreset").addEventListener("click", loadPresets);
$("avRefreshBtn").addEventListener("click", loadAvatars);
$("avSyncBtn").addEventListener("click", syncWechatAvatars);
$("avSearch").addEventListener("input", renderAvatars);
$("avOnlyBound").addEventListener("change", renderAvatars);
$("avAddPickBtn").addEventListener("click", () => {
  const uid = ($("avNewUid").value || "").trim();
  if (!uid) { toast("请先填写用户 ID"); return; }
  avatarUploadTarget = {
    uid,
    name: ($("avNewName").value || "").trim() || uid,
    desc: ($("avNewDesc").value || "").trim(),
  };
  $("avFileInput").click();
});
$("avFileInput").addEventListener("change", async (ev) => {
  const file = ev.target.files && ev.target.files[0];
  ev.target.value = "";
  if (!file || !avatarUploadTarget) return;
  try {
    const dataUrl = await readImageAsDataUrl(file);
    await apiPost("avatars/upload", { ...avatarUploadTarget, data_url: dataUrl });
    toast(`已上传 ${avatarUploadTarget.name} 的头像`);
    if ($("avNewUid") && $("avNewUid").value.trim() === avatarUploadTarget.uid) {
      $("avNewUid").value = "";
      $("avNewName").value = "";
      $("avNewDesc").value = "";
    }
    await loadAvatars();
  } catch (e) {
    toast("上传失败：" + (e.message || e));
  } finally {
    avatarUploadTarget = null;
  }
});

$("dbgSel").addEventListener("change", () => { dbgOpen.clear(); loadDebug(true); });
$("dbgSearch").addEventListener("input", () => renderDebugItems(dbgCache));
$("dbgRefresh").addEventListener("click", () => loadDebug(true));
$("dbgClear").addEventListener("click", clearDebug);
$("dbgAuto").addEventListener("change", startDbgTimer);
for (const kind of DBG_KINDS) {
  const el = $("dbgList-" + kind);
  if (!el) continue;
  el.addEventListener("scroll", () => {
    dbgStick[kind] = (el.scrollHeight - el.scrollTop - el.clientHeight) < 48;
  });
}

// ---------------- 启动
loadPrefs();
buildPrefs();

let booted = false;
function boot() {
  if (booted) return;
  booted = true;
  loadSessions().then(() => { loadState(); loadTrace(); }).catch(() => { loadState(); loadTrace(); });
  startTimers();
}

if (!bridge) {
  fail("未检测到 AstrBot 桥接，请从插件管理页重新打开");
} else {
  bridge.ready().then(boot).catch((error) => fail("桥接初始化失败：" + (error.message || error)));
  setTimeout(boot, 4000);
}
