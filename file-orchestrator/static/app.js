/* File Orchestrator — front-end (sem dependências externas). */
"use strict";

const $ = (sel, el = document) => el.querySelector(sel);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const icon = (name, cls = "") => `<svg class="icon ${cls}" aria-hidden="true"><use href="#i-${name}"/></svg>`;

const state = {
  session: null,
  processes: [],
  tab: "upload",
  selected: { upload: null, download: null },
  queue: [],          // { id, file, status, progress, message }
  uploading: false,
  files: [],
  filesQuery: "",
  procQuery: "",
};

/* ----------------------------------------------------------------- utils */
function fmtBytes(n) {
  if (n == null) return "—";
  if (n < 1024) return `${n} B`;
  const u = ["KB", "MB", "GB"];
  let v = n / 1024, i = 0;
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
  return `${v.toLocaleString("pt-BR", { maximumFractionDigits: v < 10 ? 1 : 0 })} ${u[i]}`;
}

const dateFmt = new Intl.DateTimeFormat("pt-BR", { day: "2-digit", month: "2-digit", year: "numeric", hour: "2-digit", minute: "2-digit" });
function fmtDate(iso) {
  if (!iso) return "—";
  // Datas do servidor estão em UTC; sem sufixo de fuso, trata como UTC.
  const s = /([zZ]|[+-]\d\d:?\d\d)$/.test(iso) ? iso : `${iso}Z`;
  const d = new Date(s);
  return isNaN(d) ? iso : dateFmt.format(d);
}

function extOf(name) {
  const i = name.lastIndexOf(".");
  return i > 0 ? name.slice(i).toLowerCase() : "";
}
function fileIcon(name) {
  const e = extOf(name);
  if ([".xlsx", ".xls", ".csv"].includes(e)) return "sheet";
  if ([".zip"].includes(e)) return "archive";
  return "file";
}
function shortPath(path) {
  const parts = path.split("/").filter(Boolean);
  return parts.length > 3 ? `…/${parts.slice(-2).join("/")}` : path;
}

async function api(path, opts = {}) {
  const res = await fetch(path, { headers: { Accept: "application/json" }, ...opts });
  const body = await res.json().catch(() => null);
  if (!res.ok) {
    const err = new Error((body && (body.message || body.detail)) || `Erro ${res.status}`);
    err.status = res.status;
    throw err;
  }
  return body;
}

function toast(message, kind = "ok") {
  const el = document.createElement("div");
  el.className = `toast ${kind}`;
  el.innerHTML = `${icon(kind === "ok" ? "check" : "alert")}<span>${esc(message)}</span>`;
  $("#toasts").append(el);
  setTimeout(() => el.remove(), kind === "err" ? 7000 : 4000);
}

/* ---------------------------------------------------------------- routing */
const kindOfTab = (tab) => (tab === "download" ? "download" : tab === "upload" ? "upload" : null);
const currentProcess = () => state.processes.find((p) => p.id === state.selected[kindOfTab(state.tab)]) || null;

function writeHash() {
  const pid = state.selected[kindOfTab(state.tab)];
  const hash = `#/${state.tab}${pid ? `/${pid}` : ""}`;
  if (location.hash !== hash) history.replaceState(null, "", hash);
}

function readHash() {
  const [, tab, pid] = location.hash.split("/");
  state.tab = ["upload", "processing", "download"].includes(tab) ? tab : "upload";
  const kind = kindOfTab(state.tab);
  if (kind && pid && state.processes.some((p) => p.id === pid && p[kind])) state.selected[kind] = pid;
}

/* ------------------------------------------------------------------- tabs */
function setTab(tab) {
  if (state.uploading && tab !== "upload") {
    toast("Aguarde o envio terminar para trocar de aba.", "warn");
    return;
  }
  // Mantém o processo ao trocar de aba quando ele existe nas duas.
  const prev = currentProcess();
  state.tab = tab;
  const kind = kindOfTab(tab);
  if (kind && !state.selected[kind] && prev && prev[kind]) state.selected[kind] = prev.id;
  render();
}

function renderTabs() {
  document.querySelectorAll(".tab").forEach((t) => {
    const on = t.dataset.tab === state.tab;
    t.setAttribute("aria-selected", String(on));
    t.tabIndex = on ? 0 : -1;
  });
  ["upload", "processing", "download"].forEach((t) => ($(`#view-${t}`).hidden = t !== state.tab));
}

/* ------------------------------------------------------------------- rail */
function renderRail() {
  const kind = kindOfTab(state.tab);
  $("#rail").hidden = !kind;
  $("#layout").classList.toggle("no-rail", !kind);
  if (!kind) return;

  const q = state.procQuery.trim().toLowerCase();
  const all = state.processes.filter((p) => p[kind]);
  const list = all.filter((p) => !q || `${p.name} ${p.area} ${p.description}`.toLowerCase().includes(q));
  $("#rail-count").textContent = `${all.length}`;

  if (!list.length) {
    $("#proc-list").innerHTML = `<p class="proc-none">${q ? "Nenhum processo encontrado para essa busca." : "Nenhum processo configurado para esta aba."}</p>`;
    return;
  }

  const groups = new Map();
  list.forEach((p) => groups.set(p.area || "Outros", [...(groups.get(p.area || "Outros") || []), p]));
  let html = "";
  for (const [area, procs] of groups) {
    html += `<div class="proc-group">${esc(area)}</div><ul>`;
    for (const p of procs) {
      const sel = state.selected[kind] === p.id;
      html += `<li><button class="proc" data-id="${esc(p.id)}" aria-pressed="${sel}" ${state.uploading ? "disabled" : ""}
        title="${esc(p[kind].path)}">
        <span class="proc-name">${esc(p.name)}</span>
        <span class="proc-dest">${esc(shortPath(p[kind].path))}</span>
        ${icon("check")}
      </button></li>`;
    }
    html += "</ul>";
  }
  $("#proc-list").innerHTML = html;
}

function selectProcess(pid) {
  const kind = kindOfTab(state.tab);
  if (!kind || state.uploading) return;
  state.selected[kind] = pid;
  if (kind === "upload") {
    // Arquivos ainda não enviados seguem para o novo processo, revalidados.
    state.queue = state.queue.filter((i) => !["done"].includes(i.status));
    state.queue.forEach((i) => { if (i.status !== "uploading") validateItem(i); });
  }
  render();
}

/* --------------------------------------------------------- process header */
function fillHeader(prefix, p, folder) {
  $(`#${prefix}-name`).textContent = p.name;
  $(`#${prefix}-desc`).textContent = p.description || "";
  $(`#${prefix}-area`).textContent = p.area || "—";
  $(`#${prefix}-path`).textContent = folder.path;
}

/* ----------------------------------------------------------------- upload */
let qid = 0;

function validateItem(item) {
  const p = currentProcess();
  const f = item.file;
  const max = state.session.max_upload_mb * 1024 * 1024;
  const exts = p ? p.upload.extensions : [];
  const prefixes = p ? p.upload.filename_prefixes : [];
  item.progress = 0;
  if (exts.length && !exts.includes(extOf(f.name))) {
    item.status = "invalid";
    item.message = `Formato ${extOf(f.name) || "sem extensão"} não aceito neste processo`;
  } else if (prefixes.length && !prefixes.some((x) => f.name.startsWith(x))) {
    item.status = "invalid";
    item.message = `O nome deve começar com ${prefixes.join(", ")}`;
  } else if (f.size === 0) {
    item.status = "invalid";
    item.message = "Arquivo vazio";
  } else if (f.size > max) {
    item.status = "invalid";
    item.message = `Acima do limite de ${state.session.max_upload_mb} MB`;
  } else {
    item.status = "ready";
    item.message = "";
  }
}

function addFiles(fileList) {
  const known = new Set(state.queue.map((i) => `${i.file.name}|${i.file.size}`));
  let added = 0;
  for (const file of fileList) {
    if (known.has(`${file.name}|${file.size}`)) continue;
    const item = { id: ++qid, file, status: "ready", progress: 0, message: "" };
    validateItem(item);
    state.queue.push(item);
    added++;
  }
  if (added) renderQueue();
}

const STATUS = {
  ready:     ["neutral", "clock", "Pronto"],
  invalid:   ["err", "alert", "Não aceito"],
  uploading: ["info", "refresh", "Enviando"],
  done:      ["ok", "check", "Enviado"],
  replaced:  ["ok", "check", "Substituído"],
  exists:    ["warn", "alert", "Já existe"],
  error:     ["err", "alert", "Falhou"],
};
function statusPill(status, label) {
  const [tone, ic, text] = STATUS[status];
  return `<span class="status status-${tone}">${icon(ic, status === "uploading" ? "spin" : "")}${esc(label || text)}</span>`;
}

function queueRow(item) {
  const f = item.file;
  const metaCls = ["invalid", "error"].includes(item.status) ? "is-err" : item.status === "exists" ? "is-warn" : "";
  const meta = item.message || fmtBytes(f.size);
  let actions = "";
  if (item.status === "exists") {
    actions = `<button class="btn btn-secondary btn-sm" data-act="replace" data-id="${item.id}">Substituir</button>`;
  } else if (item.status === "error") {
    actions = `<button class="btn btn-secondary btn-sm" data-act="retry" data-id="${item.id}">Tentar de novo</button>`;
  }
  if (!["uploading", "done", "replaced"].includes(item.status)) {
    actions += `<button class="icon-btn" data-act="remove" data-id="${item.id}" title="Remover da lista" aria-label="Remover ${esc(f.name)} da lista" ${state.uploading ? "disabled" : ""}>${icon("x")}</button>`;
  }
  return `<li data-row="${item.id}">
    <span class="file-icon">${icon(fileIcon(f.name))}</span>
    <div class="q-main">
      <div class="q-name" title="${esc(f.name)}">${esc(f.name)}</div>
      <div class="q-meta ${metaCls}">${esc(meta)}</div>
      ${item.status === "uploading" ? `<div class="bar" role="progressbar" aria-label="Progresso de ${esc(f.name)}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${item.progress}"><span style="width:${item.progress}%"></span></div>` : ""}
    </div>
    <div class="q-status">${statusPill(item.status, item.status === "uploading" ? `${item.progress}%` : "")}</div>
    <div class="q-actions">${actions}</div>
  </li>`;
}

function renderQueue() {
  const panel = $("#queue-panel");
  panel.hidden = state.queue.length === 0;
  $("#queue").innerHTML = state.queue.map(queueRow).join("");
  const ready = state.queue.filter((i) => i.status === "ready").length;
  const send = $("#queue-send");
  send.disabled = state.uploading || ready === 0;
  send.classList.toggle("is-busy", state.uploading);
  $("#queue-send-label").textContent = state.uploading
    ? "Enviando…"
    : ready > 1 ? `Enviar ${ready} arquivos` : "Enviar arquivo";
  $("#queue-clear").disabled = state.uploading;
  const exists = state.queue.filter((i) => i.status === "exists").length;
  const all = $("#queue-replace-all");
  all.hidden = exists < 2;
  all.disabled = state.uploading;
  all.textContent = `Substituir todos (${exists})`;
  $("#dropzone").classList.toggle("is-disabled", state.uploading);
  const done = state.queue.filter((i) => ["done", "replaced"].includes(i.status)).length;
  $("#queue-title").textContent = done && done === state.queue.length ? "Envio concluído" : "Arquivos para enviar";
}

function updateProgress(item) {
  const row = document.querySelector(`[data-row="${item.id}"]`);
  if (!row) return;
  const bar = row.querySelector(".bar");
  if (bar) {
    bar.setAttribute("aria-valuenow", item.progress);
    bar.firstElementChild.style.width = `${item.progress}%`;
  }
  const pill = row.querySelector(".q-status");
  if (pill) pill.innerHTML = statusPill("uploading", `${item.progress}%`);
}

function uploadOne(item, overwrite) {
  const p = currentProcess();
  return new Promise((resolve) => {
    const form = new FormData();
    form.append("file", item.file, item.file.name);
    form.append("overwrite", overwrite ? "true" : "false");
    const xhr = new XMLHttpRequest();
    xhr.open("POST", `/api/processes/${encodeURIComponent(p.id)}/upload`);
    xhr.responseType = "json";
    item.status = "uploading";
    item.progress = 0;
    item.message = "";
    renderQueue();
    xhr.upload.onprogress = (e) => {
      if (!e.lengthComputable) return;
      // 99% até o servidor confirmar a gravação no volume.
      item.progress = Math.min(99, Math.round((e.loaded / e.total) * 100));
      updateProgress(item);
    };
    xhr.onload = () => {
      const body = xhr.response || {};
      if (xhr.status === 200) {
        item.status = body.overwritten ? "replaced" : "done";
        item.message = body.tracked === false
          ? `${fmtBytes(body.size_bytes)} · enviado, mas o histórico não foi registrado`
          : `${fmtBytes(body.size_bytes)} · gravado em ${shortPath(body.path)}`;
      } else if (xhr.status === 409 && body.code === "exists") {
        item.status = "exists";
        item.message = "Um arquivo com esse nome já está na pasta do processo";
      } else if (xhr.status >= 400 && xhr.status < 500 && body.message) {
        item.status = "invalid";
        item.message = body.message;
      } else {
        item.status = "error";
        item.message = body.message || "Falha de conexão durante o envio.";
      }
      resolve();
    };
    xhr.onerror = () => {
      item.status = "error";
      item.message = "Falha de conexão durante o envio.";
      resolve();
    };
    xhr.send(form);
  });
}

async function runUploads(items, overwrite = false) {
  if (!items.length) return;
  state.uploading = true;
  renderRail();
  renderQueue();
  for (const item of items) await uploadOne(item, overwrite);
  state.uploading = false;
  renderRail();
  renderQueue();

  const ok = items.filter((i) => ["done", "replaced"].includes(i.status)).length;
  const exists = items.filter((i) => i.status === "exists").length;
  const failed = items.length - ok - exists;
  if (ok === items.length) toast(ok === 1 ? "Arquivo enviado." : `${ok} arquivos enviados.`);
  else if (failed) toast(`${ok} de ${items.length} enviados. Veja os detalhes na lista.`, "err");
  else toast(`${exists === 1 ? "1 arquivo já existia" : `${exists} arquivos já existiam`} na pasta. Escolha se quer substituir.`, "warn");
  loadHistory();
}

/* ---------------------------------------------------------------- history */
const HIST_STATUS = {
  SUCCESS: (r) => statusPill(r.overwritten ? "replaced" : "done"),
  FAILED: () => statusPill("error"),
  REJECTED: () => statusPill("invalid", "Recusado"),
};

function skeletonRows(cols, rows = 4) {
  const tds = Array.from({ length: cols }, (_, i) => `<td><span class="sk" style="width:${[70, 85, 60, 40, 55][i % 5]}%"></span></td>`).join("");
  return Array.from({ length: rows }, () => `<tr>${tds}</tr>`).join("");
}

let histSeq = 0;
async function loadHistory() {
  const p = currentProcess();
  if (!p || state.tab !== "upload") return;
  const seq = ++histSeq;
  const box = $("#history");
  box.innerHTML = `<div class="table-wrap"><table><tbody>${skeletonRows(5, 3)}</tbody></table></div>`;
  try {
    const rows = await api(`/api/processes/${encodeURIComponent(p.id)}/history?kind=upload&limit=25`);
    if (seq !== histSeq) return;
    if (!rows.length) {
      box.innerHTML = `<div class="empty-inline"><strong>Nenhum envio registrado ainda</strong>Cada arquivo enviado para este processo aparece aqui com data, usuário e status.</div>`;
      return;
    }
    box.innerHTML = `<div class="table-wrap"><table>
      <thead><tr><th class="hide-sm">Data e hora</th><th>Arquivo</th><th class="hide-sm">Enviado por</th><th class="num hide-sm">Tamanho</th><th>Status</th></tr></thead>
      <tbody>${rows.map((r) => `<tr>
        <td class="when hide-sm">${esc(fmtDate(r.event_ts))}</td>
        <td><div class="cell-file">${icon(fileIcon(r.file_name || ""))}<span>${esc(r.file_name || "—")}<span class="row-msg show-sm">${esc(fmtDate(r.event_ts))}</span>${r.status !== "SUCCESS" && r.message ? `<span class="row-msg">${esc(r.message)}</span>` : ""}</span></div></td>
        <td class="who hide-sm" title="${esc(r.user_email)}">${esc(r.user_email)}</td>
        <td class="num hide-sm">${fmtBytes(r.size_bytes)}</td>
        <td>${(HIST_STATUS[r.status] || (() => esc(r.status)))(r)}</td>
      </tr>`).join("")}</tbody></table></div>`;
  } catch (e) {
    if (seq !== histSeq) return;
    box.innerHTML = `<div class="empty-inline"><strong>Não foi possível carregar o histórico</strong>${esc(e.message)}<br><button class="btn btn-secondary btn-sm" data-act="hist-retry">Tentar de novo</button></div>`;
  }
}

function renderUpload() {
  const p = currentProcess();
  $("#up-empty").hidden = !!p;
  $("#up-content").hidden = !p;
  if (!p) return;
  fillHeader("up", p, p.upload);
  $("#up-exts").innerHTML = p.upload.extensions.length
    ? p.upload.extensions.map((e) => `<span class="chip">${esc(e)}</span>`).join("")
    : "Qualquer formato";
  $("#up-limit").textContent = `${state.session.max_upload_mb} MB por arquivo`;
  $("#file-input").accept = p.upload.extensions.join(",");
  renderQueue();
  loadHistory();
}

/* --------------------------------------------------------------- download */
let filesSeq = 0;
async function loadFiles() {
  const p = currentProcess();
  if (!p || state.tab !== "download") return;
  const seq = ++filesSeq;
  $("#files-count").textContent = "";
  $("#files").innerHTML = `<div class="table-wrap"><table><tbody>${skeletonRows(4, 4)}</tbody></table></div>`;
  const btn = $("#files-refresh");
  btn.classList.add("is-busy");
  try {
    const files = await api(`/api/processes/${encodeURIComponent(p.id)}/files`);
    if (seq !== filesSeq) return;
    state.files = files;
    renderFiles();
  } catch (e) {
    if (seq !== filesSeq) return;
    $("#files").innerHTML = `<div class="empty-inline"><strong>Não foi possível listar a pasta</strong>${esc(e.message)}<br><button class="btn btn-secondary btn-sm" data-act="files-retry">Tentar de novo</button></div>`;
  } finally {
    if (seq === filesSeq) btn.classList.remove("is-busy");
  }
}

function renderFiles() {
  const p = currentProcess();
  const q = state.filesQuery.trim().toLowerCase();
  const list = state.files.filter((f) => !q || f.name.toLowerCase().includes(q));
  $("#files-count").textContent = state.files.length
    ? (q ? `${list.length} de ${state.files.length}` : `${state.files.length}`)
    : "";
  if (!state.files.length) {
    $("#files").innerHTML = `<div class="empty-inline"><strong>A pasta de saída está vazia</strong>Os arquivos aparecem aqui assim que o processamento gerar os resultados.</div>`;
    return;
  }
  if (!list.length) {
    $("#files").innerHTML = `<div class="empty-inline"><strong>Nenhum arquivo com “${esc(state.filesQuery)}”</strong>Ajuste o filtro para ver os demais arquivos.</div>`;
    return;
  }
  const base = `/api/processes/${encodeURIComponent(p.id)}/files/`;
  $("#files").innerHTML = `<div class="table-wrap"><table>
    <thead><tr><th>Arquivo</th><th class="hide-sm">Modificado em</th><th class="num">Tamanho</th><th class="act"><span class="sr-only">Ações</span></th></tr></thead>
    <tbody>${list.map((f) => `<tr>
      <td><div class="cell-file">${icon(fileIcon(f.name))}<span>${esc(f.name)}</span></div></td>
      <td class="when hide-sm">${esc(fmtDate(f.modified_at))}</td>
      <td class="num">${fmtBytes(f.size_bytes)}</td>
      <td class="act"><a class="btn btn-secondary btn-sm" href="${base}${encodeURIComponent(f.name)}" download="${esc(f.name)}" aria-label="Baixar ${esc(f.name)}">${icon("download")}Baixar</a></td>
    </tr>`).join("")}</tbody></table></div>`;
}

function renderDownload() {
  const p = currentProcess();
  $("#down-empty").hidden = !!p;
  $("#down-content").hidden = !p;
  if (!p) return;
  fillHeader("down", p, p.download);
  loadFiles();
}

/* ----------------------------------------------------------------- render */
let lastView = "";
function render() {
  renderTabs();
  renderRail();
  writeHash();
  // Recarrega dados só quando a combinação aba + processo muda.
  const view = `${state.tab}:${state.selected[kindOfTab(state.tab)] || ""}`;
  if (view === lastView) return;
  lastView = view;
  if (state.tab === "upload") renderUpload();
  if (state.tab === "download") { state.filesQuery = ""; $("#files-search").value = ""; renderDownload(); }
}

/* ----------------------------------------------------------------- events */
function bindEvents() {
  $(".tabs").addEventListener("click", (e) => {
    const t = e.target.closest(".tab");
    if (t) setTab(t.dataset.tab);
  });
  $(".tabs").addEventListener("keydown", (e) => {
    if (!["ArrowLeft", "ArrowRight"].includes(e.key)) return;
    const tabs = [...document.querySelectorAll(".tab")];
    const i = tabs.findIndex((t) => t.dataset.tab === state.tab);
    const next = tabs[(i + (e.key === "ArrowRight" ? 1 : tabs.length - 1)) % tabs.length];
    setTab(next.dataset.tab);
    next.focus();
  });

  $("#proc-list").addEventListener("click", (e) => {
    const b = e.target.closest(".proc");
    if (b) selectProcess(b.dataset.id);
  });
  $("#proc-search").addEventListener("input", (e) => { state.procQuery = e.target.value; renderRail(); });

  // Drop zone
  const dz = $("#dropzone"), input = $("#file-input");
  dz.addEventListener("click", () => !state.uploading && input.click());
  dz.addEventListener("keydown", (e) => {
    if ((e.key === "Enter" || e.key === " ") && !state.uploading) { e.preventDefault(); input.click(); }
  });
  input.addEventListener("change", () => { addFiles(input.files); input.value = ""; });
  let depth = 0;
  dz.addEventListener("dragenter", (e) => { e.preventDefault(); depth++; dz.classList.add("is-over"); });
  dz.addEventListener("dragover", (e) => e.preventDefault());
  dz.addEventListener("dragleave", () => { if (--depth <= 0) { depth = 0; dz.classList.remove("is-over"); } });
  dz.addEventListener("drop", (e) => {
    e.preventDefault();
    depth = 0;
    dz.classList.remove("is-over");
    if (!state.uploading) addFiles(e.dataTransfer.files);
  });
  // Evita que soltar um arquivo fora da área abra o arquivo no navegador.
  window.addEventListener("dragover", (e) => e.preventDefault());
  window.addEventListener("drop", (e) => e.preventDefault());

  $("#queue-send").addEventListener("click", () => runUploads(state.queue.filter((i) => i.status === "ready")));
  $("#queue-clear").addEventListener("click", () => { state.queue = []; renderQueue(); });
  $("#queue-replace-all").addEventListener("click", () => runUploads(state.queue.filter((i) => i.status === "exists"), true));
  $("#queue").addEventListener("click", (e) => {
    const b = e.target.closest("[data-act]");
    if (!b) return;
    const item = state.queue.find((i) => i.id === Number(b.dataset.id));
    if (!item) return;
    if (b.dataset.act === "remove") { state.queue = state.queue.filter((i) => i !== item); renderQueue(); }
    if (b.dataset.act === "replace") runUploads([item], true);
    if (b.dataset.act === "retry") runUploads([item], false);
  });

  $("#hist-refresh").addEventListener("click", loadHistory);
  $("#files-refresh").addEventListener("click", loadFiles);
  $("#files-search").addEventListener("input", (e) => { state.filesQuery = e.target.value; renderFiles(); });
  document.addEventListener("click", (e) => {
    const b = e.target.closest("[data-act='hist-retry'], [data-act='files-retry'], [data-copy]");
    if (!b) return;
    if (b.dataset.act === "hist-retry") loadHistory();
    else if (b.dataset.act === "files-retry") loadFiles();
    else copyText($(`#${b.dataset.copy}`).textContent);
  });

  window.addEventListener("hashchange", () => { readHash(); render(); });
  window.addEventListener("beforeunload", (e) => { if (state.uploading) e.preventDefault(); });
}

async function copyText(text) {
  try {
    await navigator.clipboard.writeText(text);
    toast("Caminho copiado.");
  } catch {
    toast("Não foi possível copiar. Selecione o caminho e copie manualmente.", "warn");
  }
}

/* ------------------------------------------------------------------- boot */
async function boot() {
  bindEvents();
  try {
    const [session, processes] = await Promise.all([api("/api/session"), api("/api/processes")]);
    state.session = session;
    state.processes = processes;
  } catch (e) {
    document.querySelector(".layout").innerHTML = `<div class="empty-pick" style="grid-column:1/-1">
      <span class="empty-icon">${icon("alert")}</span><h1>O app não conseguiu carregar</h1>
      <p>${esc(e.message)}. Recarregue a página; se continuar, acione o responsável pelo app.</p></div>`;
    return;
  }
  const s = state.session;
  if (s.env_label) { $("#env-badge").textContent = s.env_label; $("#env-badge").hidden = false; }
  $("#user-email").textContent = s.user;
  $("#avatar").textContent = s.user.split("@")[0].split(/[._-]/).filter(Boolean).slice(0, 2).map((x) => x[0].toUpperCase()).join("");
  $("#user").hidden = false;
  $("#user").title = s.user;
  readHash();
  render();
}

boot();
