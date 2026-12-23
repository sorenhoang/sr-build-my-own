// Shared test UI for elasticsearch-cdc. Plain JS, no build step, no dependencies.
// It only knows the API contract in ../api-spec.md, never which language is behind it.
"use strict";

const { apiBaseUrl, syncTimeoutMs, syncPollMs } = window.CDC_CONFIG;
const $ = (selector) => document.querySelector(selector);

const els = {
  status: $("#backend-status"),
  cdc: $("#cdc-status"),
  form: $("#product-form"),
  saveButton: $("#save-button"),
  cancelEdit: $("#cancel-edit"),
  formMessage: $("#form-message"),
  sync: $("#sync-status"),
  rows: $("#product-rows"),
  reload: $("#reload-products"),
  searchBox: $("#search-box"),
  live: $("#live-search"),
  searchMeta: $("#search-meta"),
  results: $("#search-results"),
};

// ---------------------------------------------------------------- API client

class ApiError extends Error {}

async function api(method, path, body) {
  let response;
  try {
    response = await fetch(apiBaseUrl + path, {
      method,
      headers: body === undefined ? {} : { "Content-Type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch {
    throw new ApiError(`Backend not reachable at ${apiBaseUrl} (is it running, with CORS enabled?)`);
  }
  if (response.status === 204) return null;
  const text = await response.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch { /* non-JSON body */ }
  if (!response.ok) {
    throw new ApiError(data?.error ?? `${method} ${path} failed with HTTP ${response.status}`);
  }
  return data;
}

// ---------------------------------------------------------------- helpers

function escapeHtml(text) {
  return String(text ?? "")
    .replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;").replaceAll("'", "&#39;");
}

// Highlight fragments are user data with <em> tags added by Elasticsearch. Escape everything,
// then turn back on only the exact <em> and </em> tags: safe even if a product name is "<script>".
function safeHighlight(fragment) {
  return escapeHtml(fragment).replaceAll("&lt;em&gt;", "<em>").replaceAll("&lt;/em&gt;", "</em>");
}

function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  Object.assign(node, props);
  for (const child of children) node.append(child);
  return node;
}

const formatPrice = (price) => Number(price).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const formatTime = (iso) => (iso ? new Date(iso).toLocaleTimeString() : "");
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// ---------------------------------------------------------------- backend status

async function checkHealth() {
  try {
    const health = await api("GET", "/health");
    els.status.className = "status status-ok";
    els.status.textContent = `${health?.implementation ?? "unknown"} backend · ${apiBaseUrl}`;
  } catch {
    els.status.className = "status status-bad";
    els.status.textContent = `No backend on ${apiBaseUrl}`;
    els.cdc.hidden = true;
    return;
  }
  checkCdc();
}

const formatBytes = (n) =>
  n < 1024 ? `${n} B` : n < 1024 ** 2 ? `${(n / 1024).toFixed(1)} KB` : `${(n / 1024 ** 2).toFixed(1)} MB`;

// GET /cdc/status: how far the slot is behind. Red when nothing streams or something was rejected.
async function checkCdc() {
  els.cdc.hidden = false;
  try {
    const s = await api("GET", "/cdc/status");
    const bad = !s.active || s.deadLetters > 0;
    els.cdc.className = `status ${bad ? "status-bad" : s.lagBytes > 0 ? "status-unknown" : "status-ok"}`;
    els.cdc.textContent = `${s.active ? "streaming" : "not streaming"} · lag ${formatBytes(s.lagBytes)}` +
      (s.deadLetters > 0 ? ` · ${s.deadLetters} dead letters` : "");
    els.cdc.title = `slot ${s.slot} · confirmed ${s.confirmedLsn} · WAL ${s.walLsn} · retained ${formatBytes(s.retainedWalBytes)}`;
  } catch (error) {
    els.cdc.className = "status status-bad";
    els.cdc.textContent = error.message;
    els.cdc.title = "";
  }
}

// ---------------------------------------------------------------- Postgres side

let products = [];

async function loadProducts() {
  try {
    products = await api("GET", "/products");
    renderProducts();
  } catch (error) {
    els.rows.replaceChildren(el("tr", {}, el("td", { colSpan: 6, className: "message", textContent: error.message })));
  }
}

function renderProducts() {
  if (products.length === 0) {
    els.rows.replaceChildren(el("tr", {}, el("td", { colSpan: 6, className: "muted", textContent: "No products yet." })));
    return;
  }
  const editingId = els.form.elements.id.value;
  els.rows.replaceChildren(...products.map((p) => {
    const edit = el("button", { type: "button", className: "ghost small", textContent: "Edit" });
    edit.addEventListener("click", () => startEdit(p));
    const remove = el("button", { type: "button", className: "danger small", textContent: "Delete" });
    remove.addEventListener("click", () => deleteProduct(p));
    return el("tr", { className: String(p.id) === editingId ? "editing" : "" },
      el("td", { textContent: p.id }),
      el("td", { textContent: p.name }),
      el("td", { textContent: p.category }),
      el("td", { className: "num", textContent: formatPrice(p.price) }),
      el("td", { className: "muted", textContent: formatTime(p.updatedAt) }),
      el("td", { className: "actions" }, edit, " ", remove));
  }));
}

function readForm() {
  const f = els.form.elements;
  return {
    name: f.name.value.trim(),
    description: f.description.value.trim() || null,
    category: f.category.value.trim(),
    price: Number(f.price.value),
    tags: f.tags.value.split(",").map((t) => t.trim()).filter(Boolean),
  };
}

function startEdit(product) {
  const f = els.form.elements;
  f.id.value = product.id;
  f.name.value = product.name;
  f.description.value = product.description ?? "";
  f.category.value = product.category;
  f.price.value = product.price;
  f.tags.value = (product.tags ?? []).join(", ");
  els.saveButton.textContent = `Update #${product.id}`;
  els.cancelEdit.hidden = false;
  setFormMessage("");
  renderProducts();
  f.name.focus();
}

function resetForm() {
  els.form.reset();
  els.form.elements.id.value = "";
  els.saveButton.textContent = "Create product";
  els.cancelEdit.hidden = true;
  renderProducts();
}

function setFormMessage(text, ok = false) {
  els.formMessage.textContent = text;
  els.formMessage.className = ok ? "message ok" : "message";
}

async function saveProduct(event) {
  event.preventDefault();
  const id = els.form.elements.id.value;
  const input = readForm();
  els.saveButton.disabled = true;
  try {
    const saved = id ? await api("PUT", `/products/${id}`, input) : await api("POST", "/products", input);
    setFormMessage(id ? `Updated #${saved.id} in Postgres.` : `Created #${saved.id} in Postgres.`, true);
    resetForm();
    await loadProducts();
    watchSync(saved, "upsert");
  } catch (error) {
    setFormMessage(error.message);
  } finally {
    els.saveButton.disabled = false;
  }
}

async function deleteProduct(product) {
  try {
    await api("DELETE", `/products/${product.id}`);
    if (els.form.elements.id.value === String(product.id)) resetForm();
    setFormMessage(`Deleted #${product.id} from Postgres.`, true);
    await loadProducts();
    watchSync(product, "delete");
  } catch (error) {
    setFormMessage(error.message);
  }
}

// ---------------------------------------------------------------- CDC sync watcher
// After a write to Postgres, poll search until Elasticsearch reflects it. The time it takes is
// your end-to-end CDC latency: WAL -> worker -> ES bulk -> ES refresh (about 1 s by default).

let syncRun = 0;

async function watchSync(product, kind) {
  const run = ++syncRun; // a newer write cancels the older watcher
  const started = performance.now();
  const what = kind === "delete" ? `delete of #${product.id}` : `#${product.id} "${product.name}"`;
  showSync("pending", `Waiting for ${what} to reach Elasticsearch…`);

  while (performance.now() - started < syncTimeoutMs) {
    await delay(syncPollMs);
    if (run !== syncRun) return;
    try {
      const result = await api("GET", `/search?q=${encodeURIComponent(product.name)}&size=50`);
      const hit = result.hits.find((h) => String(h.id) === String(product.id));
      const synced = kind === "delete" ? !hit : hit && matches(hit.product, product);
      if (synced) {
        const seconds = ((performance.now() - started) / 1000).toFixed(2);
        showSync("done", `✓ ${what} visible in search after ${seconds} s`);
        if (els.searchBox.value.trim()) runSearch();
        return;
      }
    } catch { /* keep trying until the timeout; the status badge shows connectivity */ }
  }
  if (run === syncRun) {
    showSync("failed", `✗ ${what} not in search after ${syncTimeoutMs / 1000} s. Is the CDC worker running?`);
  }
}

// Compare the fields the user can edit. updatedAt formats can legitimately differ between
// what Postgres returned and what the worker wrote to ES, so it isn't compared.
function matches(doc, product) {
  return doc && doc.name === product.name
    && Number(doc.price) === Number(product.price)
    && (doc.category ?? null) === (product.category ?? null)
    && (doc.description ?? null) === (product.description ?? null);
}

function showSync(state, text) {
  els.sync.hidden = false;
  els.sync.className = `sync ${state}`;
  els.sync.textContent = text;
}

// ---------------------------------------------------------------- Elasticsearch side

const BADGES = [
  { prefix: "name.prefix", label: "prefix", css: "badge-prefix" },
  { prefix: "name.infix", label: "infix", css: "badge-infix" },
  { prefix: "name", label: "word", css: "badge-word", exact: true },
  { prefix: "description", label: "description", css: "badge-other" },
];

function badgesFor(highlight) {
  const fields = Object.keys(highlight ?? {});
  return BADGES
    .filter((b) => fields.some((f) => (b.exact ? f === b.prefix : f === b.prefix || f.startsWith(b.prefix + "."))))
    .map((b) => el("span", { className: `badge ${b.css}`, textContent: b.label }));
}

// Pick the most informative highlighted version of a field: prefix, then infix, then word.
function bestFragment(highlight, field, ...subfields) {
  for (const key of [...subfields.map((s) => `${field}.${s}`), field]) {
    if (highlight?.[key]?.length) return highlight[key][0];
  }
  return null;
}

let searchSeq = 0;

async function runSearch() {
  const q = els.searchBox.value.trim();
  const seq = ++searchSeq; // responses can arrive out of order; only render the latest
  if (!q) {
    els.results.replaceChildren();
    els.searchMeta.textContent = "";
    return;
  }
  try {
    const result = await api("GET", `/search?q=${encodeURIComponent(q)}&size=20`);
    if (seq !== searchSeq) return;
    els.searchMeta.textContent = `${result.total} hit${result.total === 1 ? "" : "s"} · ${result.tookMs} ms in Elasticsearch`;
    els.results.replaceChildren(...result.hits.map(renderHit));
  } catch (error) {
    if (seq !== searchSeq) return;
    els.searchMeta.textContent = error.message;
    els.results.replaceChildren();
  }
}

function renderHit(hit) {
  const p = hit.product ?? {};
  const title = el("span");
  const nameFragment = bestFragment(hit.highlight, "name", "prefix", "infix");
  if (nameFragment) title.innerHTML = safeHighlight(nameFragment);
  else title.textContent = p.name ?? `#${hit.id}`;

  const desc = el("div", { className: "result-desc" });
  const descFragment = bestFragment(hit.highlight, "description", "prefix", "infix");
  if (descFragment) desc.innerHTML = safeHighlight(descFragment);
  else desc.textContent = p.description ?? "";

  return el("li", {},
    el("div", { className: "result-title" }, title, ...badgesFor(hit.highlight)),
    desc,
    el("div", { className: "result-meta" },
      `#${hit.id} · ${p.category ?? "?"} · ${formatPrice(p.price ?? 0)} · score ${Number(hit.score).toFixed(2)}`,
      ...(p.tags ?? []).map((t) => el("span", { className: "badge badge-other", textContent: t }))));
}

function debounce(fn, ms) {
  let timer;
  return (...args) => { clearTimeout(timer); timer = setTimeout(() => fn(...args), ms); };
}

// ---------------------------------------------------------------- wiring

els.form.addEventListener("submit", saveProduct);
els.cancelEdit.addEventListener("click", () => { resetForm(); setFormMessage(""); });
els.reload.addEventListener("click", loadProducts);
els.searchBox.addEventListener("input", debounce(runSearch, 150));

let liveTimer = null;
els.live.addEventListener("change", () => {
  clearInterval(liveTimer);
  liveTimer = els.live.checked ? setInterval(runSearch, 1000) : null;
});

checkHealth();
setInterval(checkHealth, 2000);
loadProducts();
