//! Embedded self-hosted fonts stylesheet and Swiss Obsidian (Glacial Harmony) HTML pages
//! for OBS Dock, Broadcast Overlay, and Clip Player (SSE real-time updates with polling fallback).

pub(crate) const FONTS_CSS: &str = r#"/* Self-hosted offline Cyrillic + Latin typography: Unbounded (wordmark) + Geologica + JetBrains Mono */
@font-face { font-family:'Unbounded'; font-style:normal; font-weight:600; font-display:swap; src:url(/fonts/unbounded-600-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'Unbounded'; font-style:normal; font-weight:600; font-display:swap; src:url(/fonts/unbounded-600-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+02BB-02BC,U+02C6,U+02DA,U+02DC,U+0304,U+0308,U+0329,U+2000-206F,U+20AC,U+2122,U+2191,U+2193,U+2212,U+2215,U+FEFF,U+FFFD; }
@font-face { font-family:'Geologica'; font-style:normal; font-weight:400; font-display:swap; src:url(/fonts/geologica-400-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'Geologica'; font-style:normal; font-weight:400; font-display:swap; src:url(/fonts/geologica-400-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
@font-face { font-family:'Geologica'; font-style:normal; font-weight:500; font-display:swap; src:url(/fonts/geologica-500-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'Geologica'; font-style:normal; font-weight:500; font-display:swap; src:url(/fonts/geologica-500-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
@font-face { font-family:'Geologica'; font-style:normal; font-weight:600; font-display:swap; src:url(/fonts/geologica-600-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'Geologica'; font-style:normal; font-weight:600; font-display:swap; src:url(/fonts/geologica-600-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
@font-face { font-family:'JetBrains Mono'; font-style:normal; font-weight:400; font-display:swap; src:url(/fonts/jetbrains-mono-400-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'JetBrains Mono'; font-style:normal; font-weight:400; font-display:swap; src:url(/fonts/jetbrains-mono-400-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
@font-face { font-family:'JetBrains Mono'; font-style:normal; font-weight:600; font-display:swap; src:url(/fonts/jetbrains-mono-600-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'JetBrains Mono'; font-style:normal; font-weight:600; font-display:swap; src:url(/fonts/jetbrains-mono-600-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
"#;

pub(crate) const DOCK_HTML: &str = r#"<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>TMSbot · Пульт OBS</title>
<link rel="stylesheet" href="/fonts/fonts.css">
<style>
  :root {
    --surface-oled: #0b0b13;
    --surface-canvas: #11111b;
    --surface-panel: #181825;
    --surface-elevated: #1e1e2e;
    --surface-control: #313244;
    --surface-control-hover: #45475a;
    --seam: rgba(205, 214, 244, 0.08);
    --seam-strong: rgba(205, 214, 244, 0.16);
    --specular-top: rgba(205, 214, 244, 0.06);
    --hover-wash: rgba(205, 214, 244, 0.04);
    --text-primary: #cdd6f4;
    --text-secondary: #a6adc8;
    --text-dim: #7f849c;
    --text-on-accent: #11111b;
    --accent: #89dceb;
    --accent-subtle: rgba(137, 220, 235, 0.07);
    --accent-border: rgba(137, 220, 235, 0.45);
    --soul: #cba6f7;
    --success: #a6e3a1;
    --warning: #f9e2af;
    --danger: #f38ba8;
    --danger-tint: rgba(243, 139, 168, 0.12);
    --danger-border: rgba(243, 139, 168, 0.36);
    --grad-hero: linear-gradient(180deg, rgba(30, 30, 46, 0.96) 0%, rgba(24, 24, 37, 0.96) 100%);
    --grad-beam: linear-gradient(90deg, #89dceb 0%, rgba(137, 220, 235, 0.56) 45%, rgba(203, 166, 247, 0.62) 80%, transparent 100%);
    --font-display: 'Unbounded', 'Geologica', sans-serif;
    --font-sans: 'Geologica', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    --font-mono: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, monospace;
    --dur-fast: 140ms;
    --ease: cubic-bezier(0.22, 1, 0.36, 1);
  }
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  html, body { min-height: 100%; }
  body {
    background: var(--surface-canvas);
    color: var(--text-primary);
    font-family: var(--font-sans);
    font-size: 14px;
    line-height: 1.4;
    padding: 12px;
    user-select: none;
    overflow-y: auto;
    -webkit-font-smoothing: antialiased;
  }
  ::-webkit-scrollbar { width: 6px; height: 6px; }
  ::-webkit-scrollbar-track { background: var(--surface-canvas); }
  ::-webkit-scrollbar-thumb { background: var(--surface-control); border-radius: 0; }
  ::-webkit-scrollbar-thumb:hover { background: var(--surface-control-hover); }

  .dock { max-width: 440px; margin: 0 auto; }

  .frame {
    position: relative;
    border: 1px solid var(--seam-strong);
    background: var(--seam);
    border-radius: 0;
  }
  .matrix {
    display: grid;
    grid-template-columns: 1fr;
    gap: 1px;
    background: var(--seam);
  }

  .cell--hero {
    position: relative;
    background: var(--grad-hero);
    box-shadow: inset 0 1px 0 rgba(205, 214, 244, 0.08);
    padding: 12px;
    display: flex;
    flex-direction: column;
    gap: 8px;
  }
  .cell--hero::before {
    content: "";
    position: absolute;
    top: 0;
    left: 0;
    right: 0;
    height: 1.5px;
    background: var(--grad-beam);
    pointer-events: none;
  }

  .dock__header-top {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }
  .dock__title {
    font-family: var(--font-display);
    font-size: 14px;
    font-weight: 600;
    letter-spacing: -0.02em;
    color: var(--text-primary);
  }
  .dock__status-bar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 4px 12px;
    font-family: var(--font-mono);
    font-size: 12px;
    font-variant-numeric: tabular-nums;
  }
  .dock__tag {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    color: var(--text-dim);
  }
  .dock__tag.is-ok { color: var(--success); }
  .dock__tag.is-accent { color: var(--accent); }
  .dock__tag.is-warn { color: var(--warning); }

  .lamp {
    display: inline-block;
    width: 6px;
    height: 6px;
    border-radius: 0;
    background: var(--text-dim);
    flex-shrink: 0;
  }
  .lamp--ok { background: var(--success); }
  .lamp--sky { background: var(--accent); }
  .lamp--warn { background: var(--warning); }

  .dock__section {
    display: flex;
    flex-direction: column;
    gap: 12px;
    background: var(--surface-panel);
    box-shadow: inset 0 1px 0 var(--specular-top);
    padding: 12px;
  }

  .card-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }
  .label-row {
    display: inline-flex;
    align-items: center;
    gap: 8px;
    font-size: 12px;
    font-weight: 500;
    color: var(--text-secondary);
  }
  .label-row.is-playing { color: var(--accent); }
  .label-row.is-paused { color: var(--warning); }

  .timecode {
    font-family: var(--font-mono);
    font-size: 12px;
    font-weight: 600;
    color: var(--text-secondary);
    font-variant-numeric: tabular-nums;
  }

  .np-title {
    font-size: 14px;
    font-weight: 600;
    color: var(--text-primary);
    line-height: 1.35;
    word-break: break-word;
  }
  .np-title.is-idle {
    color: var(--text-secondary);
    font-weight: 400;
  }
  .np-meta {
    margin-top: 4px;
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 4px;
    font-size: 12px;
    color: var(--text-dim);
    font-variant-numeric: tabular-nums;
  }
  .np-meta .req { font-family: var(--font-mono); color: var(--text-secondary); }
  .np-meta .clip { color: var(--soul); font-weight: 500; }
  .np-meta .prov { font-family: var(--font-mono); color: var(--text-dim); }

  .prog {
    height: 3px;
    border-radius: 0;
    background: var(--surface-control);
    overflow: hidden;
  }
  .prog-fill {
    height: 100%;
    width: 100%;
    transform-origin: left center;
    transform: scaleX(0);
    background: var(--accent);
    transition: transform 360ms var(--ease), background-color var(--dur-fast) var(--ease);
  }
  .prog-fill.is-paused { background: var(--warning); }

  .actions {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 4px;
  }
  .btn {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    min-height: 32px;
    padding: 4px 12px;
    border-radius: 0;
    border: 1px solid var(--seam-strong);
    background: var(--surface-control);
    color: var(--text-primary);
    font-family: var(--font-sans);
    font-size: 12px;
    font-weight: 500;
    cursor: pointer;
    white-space: nowrap;
    box-shadow: inset 0 1px 0 var(--specular-top);
    transition:
      background-color var(--dur-fast) var(--ease),
      border-color var(--dur-fast) var(--ease),
      color var(--dur-fast) var(--ease),
      transform 100ms var(--ease);
  }
  .btn:hover {
    background: var(--surface-control-hover);
    border-color: var(--accent-border);
    color: var(--accent);
  }
  .btn:active { transform: scale(0.98); }
  .btn:focus-visible { outline: 2px solid var(--accent); outline-offset: -2px; }

  .btn--ink {
    background: var(--text-primary);
    border-color: var(--text-primary);
    color: var(--text-on-accent);
    font-weight: 600;
    box-shadow: none;
  }
  .btn--ink:hover {
    background: var(--accent);
    border-color: var(--accent);
    color: var(--text-on-accent);
  }
  .btn--danger {
    background: transparent;
    border-color: var(--danger-border);
    color: var(--danger);
    box-shadow: none;
  }
  .btn--danger:hover {
    background: var(--danger-tint);
    border-color: var(--danger);
    color: var(--danger);
  }
  .btn--ghost {
    background: transparent;
    border-color: var(--seam);
    color: var(--text-secondary);
    box-shadow: none;
  }
  .btn--ghost:hover {
    background: var(--hover-wash);
    border-color: var(--seam-strong);
    color: var(--text-primary);
  }
  .btn--selected {
    background: var(--accent-subtle);
    border-color: var(--accent);
    color: var(--accent);
    font-weight: 600;
    box-shadow: none;
  }
  .btn--selected:hover {
    background: var(--accent-subtle);
    border-color: var(--accent);
    color: var(--accent);
  }
  .btn--compact {
    min-height: 28px;
    padding: 4px 8px;
  }

  .vol-row {
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .vol-label {
    font-size: 12px;
    color: var(--text-secondary);
    white-space: nowrap;
  }
  .vol-slider {
    -webkit-appearance: none;
    appearance: none;
    flex: 1;
    height: 4px;
    border-radius: 0;
    background: var(--surface-control);
    outline: none;
    cursor: pointer;
  }
  .vol-slider::-webkit-slider-thumb {
    -webkit-appearance: none;
    appearance: none;
    width: 10px;
    height: 16px;
    border-radius: 0;
    background: var(--text-primary);
    border: 1px solid var(--surface-canvas);
    cursor: pointer;
  }
  .vol-slider::-webkit-slider-thumb:hover { background: var(--accent); }
  .vol-slider:focus-visible { outline: 2px solid var(--accent); outline-offset: 4px; }
  .vol-val { min-width: 36px; text-align: right; }

  .head-actions { display: inline-flex; align-items: center; gap: 4px; flex-shrink: 0; }
  .section-title {
    display: inline-flex;
    align-items: center;
    gap: 8px;
    font-size: 14px;
    font-weight: 600;
    color: var(--text-primary);
    white-space: nowrap;
  }
  .count {
    font-family: var(--font-mono);
    font-size: 12px;
    font-weight: 600;
    color: var(--text-dim);
    font-variant-numeric: tabular-nums;
  }
  .count.has-items { color: var(--accent); }

  .add-row { display: flex; gap: 4px; }
  .add-row input {
    flex: 1;
    min-width: 0;
    height: 32px;
    padding: 0 12px;
    border-radius: 0;
    background: var(--surface-oled);
    border: 1px solid var(--seam);
    color: var(--text-primary);
    font-family: var(--font-sans);
    font-size: 12px;
    outline: none;
    transition: border-color var(--dur-fast) var(--ease);
  }
  .add-row input:focus { border-color: var(--accent); }
  .add-row input::placeholder { color: var(--text-dim); }

  .oled {
    background: var(--surface-oled);
    border: 1px solid var(--seam);
    border-radius: 0;
    max-height: 280px;
    overflow-y: auto;
  }
  .queue-list { list-style: none; }
  .queue-item {
    display: grid;
    grid-template-columns: 20px minmax(0, 1fr) auto;
    align-items: center;
    gap: 8px;
    min-height: 44px;
    padding: 4px 8px 4px 12px;
    border-bottom: 1px solid var(--seam);
  }
  .queue-item:last-child { border-bottom: none; }
  .queue-idx {
    font-family: var(--font-mono);
    font-size: 12px;
    color: var(--text-dim);
    font-variant-numeric: tabular-nums;
  }
  .queue-item:first-child .queue-idx { color: var(--accent); }
  .queue-body {
    min-width: 0;
    display: flex;
    flex-direction: column;
    gap: 0;
  }
  .queue-track {
    min-width: 0;
    font-size: 14px;
    font-weight: 500;
    line-height: 1.3;
    color: var(--text-primary);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .queue-meta {
    font-family: var(--font-mono);
    font-size: 12px;
    line-height: 1.25;
    color: var(--text-dim);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .queue-meta .clip-tag { color: var(--soul); }
  .queue-actions { display: inline-flex; align-items: center; gap: 2px; }
  .queue-btn {
    min-width: 24px;
    height: 24px;
    padding: 0 4px;
    border-radius: 0;
    border: 1px solid transparent;
    background: transparent;
    color: var(--text-secondary);
    font-family: var(--font-mono);
    font-size: 12px;
    cursor: pointer;
    transition:
      color var(--dur-fast) var(--ease),
      background-color var(--dur-fast) var(--ease),
      border-color var(--dur-fast) var(--ease);
  }
  .queue-btn:hover:not(:disabled) {
    color: var(--accent);
    background: var(--surface-control);
    border-color: var(--seam-strong);
  }
  .queue-btn:disabled { opacity: 0.25; cursor: default; }
  .queue-btn--rm { font-family: var(--font-sans); font-size: 14px; }
  .queue-btn--rm:hover:not(:disabled) {
    color: var(--danger);
    background: var(--danger-tint);
    border-color: var(--danger-border);
  }
  .queue-empty {
    padding: 16px 12px;
    font-size: 12px;
    color: var(--text-dim);
    text-align: center;
  }

  @media (prefers-reduced-motion: reduce) {
    .prog-fill, .btn, .add-row input, .queue-btn { transition: none; }
  }
</style>
</head>
<body>
  <div class="dock">
    <div class="frame">
      <div class="matrix">
        <header class="cell--hero">
          <div class="dock__header-top">
            <span class="dock__title">TMSbot</span>
            <div class="dock__status-bar">
              <span id="obs-badge" class="dock__tag"><span class="lamp"></span><span>OBS выкл</span></span>
              <span id="status" class="dock__tag"><span class="lamp"></span><span>Ожидание</span></span>
            </div>
          </div>
        </header>

        <section class="dock__section">
          <div class="card-head">
            <span id="np-state-wrap" class="label-row"><span id="live-dot" class="lamp"></span><span id="np-state">Сейчас играет</span></span>
            <span id="np-time" class="timecode">--:-- / --:--</span>
          </div>
          <div>
            <div id="np-title" class="np-title is-idle">Ничего не играет</div>
            <div id="np-sub" class="np-meta">Фоновая музыка активна</div>
          </div>
          <div class="prog"><div id="prog-fill" class="prog-fill"></div></div>
          <div class="actions">
            <button id="pause-btn" type="button" class="btn" onclick="post('/api/pause')">Пауза</button>
            <button type="button" class="btn btn--ink" onclick="post('/api/skip')">Пропустить</button>
            <button type="button" class="btn btn--danger" onclick="post('/api/ban')">В бан</button>
          </div>
          <div class="vol-row">
            <label class="vol-label" for="vol-slider">Громкость</label>
            <input id="vol-slider" class="vol-slider" type="range" min="5" max="100" value="85">
            <span id="vol-val" class="timecode vol-val">85%</span>
          </div>
        </section>

        <section class="dock__section">
          <div class="card-head">
            <span class="section-title">Очередь <span id="q-count" class="count">0</span></span>
            <div class="head-actions">
              <button id="close-q-btn" type="button" class="btn btn--ghost btn--compact" onclick="post('/api/queue/toggle-accepting')">Закрыть приём</button>
              <button type="button" class="btn btn--ghost btn--compact" onclick="post('/api/clear')">Очистить</button>
            </div>
          </div>
          <form class="add-row" onsubmit="addManual(event)">
            <input id="manual-input" type="text" placeholder="Ссылка или название трека">
            <button class="btn" type="submit">Добавить</button>
          </form>
          <div class="oled">
            <ul id="q-list" class="queue-list">
              <li class="queue-empty">Очередь пуста</li>
            </ul>
          </div>
        </section>
      </div>
    </div>
  </div>

<script>
async function post(url) {
  try { await fetch(url, { method: 'POST' }); if (!sseConnected) refresh(); } catch (e) {}
}
async function moveItem(from, to) {
  try {
    await fetch('/api/queue/move', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ from, to }) });
    if (!sseConnected) refresh();
  } catch (e) {}
}
let volDragging = false;
let volLastSent = 0;
const volSlider = document.getElementById('vol-slider');
const volVal = document.getElementById('vol-val');
function sendVolume(v, force) {
  const now = Date.now();
  if (!force && now - volLastSent < 80) return;
  volLastSent = now;
  fetch('/api/volume', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ volume: v }) }).catch(() => {});
}
volSlider.addEventListener('pointerdown', () => { volDragging = true; });
volSlider.addEventListener('pointerup', () => { volDragging = false; sendVolume(Number(volSlider.value), true); });
volSlider.addEventListener('blur', () => { volDragging = false; });
volSlider.addEventListener('input', () => {
  const v = Number(volSlider.value);
  volVal.textContent = `${v}%`;
  sendVolume(v, false);
});
volSlider.addEventListener('change', () => {
  volDragging = false;
  const v = Number(volSlider.value);
  volVal.textContent = `${v}%`;
  sendVolume(v, true);
});
async function addManual(e) {
  e.preventDefault();
  const inp = document.getElementById('manual-input');
  const q = inp.value.trim();
  if (!q) return;
  inp.value = '';
  try {
    await fetch('/api/add', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ query: q }) });
    if (!sseConnected) refresh();
  } catch (err) {}
}
function esc(s) { const d = document.createElement('div'); d.textContent = s || ''; return d.innerHTML; }
function fmtDur(sec) {
  if (typeof sec !== 'number' || !isFinite(sec) || sec < 0) return '--:--';
  const m = Math.floor(sec / 60), s = Math.floor(sec % 60);
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}
function renderState(s) {
  const obs = document.getElementById('obs-badge');
  obs.className = s.obs_connected ? 'dock__tag is-ok' : 'dock__tag';
  obs.innerHTML = s.obs_connected ? '<span class="lamp lamp--ok"></span><span>OBS</span>' : '<span class="lamp"></span><span>OBS выкл</span>';

  const badge = document.getElementById('status');
  if (s.paused_by_bot) {
    badge.className = 'dock__tag is-accent';
    badge.innerHTML = '<span class="lamp lamp--sky"></span><span>Фон на паузе</span>';
  } else if (s.bot_running) {
    badge.className = 'dock__tag is-ok';
    badge.innerHTML = '<span class="lamp lamp--ok"></span><span>Активен</span>';
  } else {
    badge.className = 'dock__tag is-warn';
    badge.innerHTML = '<span class="lamp lamp--warn"></span><span>Остановлен</span>';
  }

  const dotEl = document.getElementById('live-dot');
  const stateWrap = document.getElementById('np-state-wrap');
  const stateEl = document.getElementById('np-state');
  const timeEl = document.getElementById('np-time');
  const titleEl = document.getElementById('np-title');
  const subEl = document.getElementById('np-sub');
  const fillEl = document.getElementById('prog-fill');
  const pauseBtn = document.getElementById('pause-btn');

  pauseBtn.textContent = s.player_paused ? 'Продолжить' : 'Пауза';

  if (s.now_playing) {
    dotEl.className = s.player_paused ? 'lamp lamp--warn' : 'lamp lamp--sky';
    stateWrap.className = s.player_paused ? 'label-row is-paused' : 'label-row is-playing';
    stateEl.textContent = s.player_paused ? 'На паузе' : 'Сейчас играет';
    const dur = s.now_playing.duration_seconds;
    timeEl.textContent = dur ? `${fmtDur(s.elapsed_seconds)} / ${fmtDur(dur)}` : `${fmtDur(s.elapsed_seconds)} / --:--`;
    titleEl.textContent = s.now_playing.title;
    titleEl.className = 'np-title';
    const parts = [`<span class="req">@${esc(s.now_playing.requester)}</span>`];
    if (s.now_playing.with_clip) parts.push(`<span class="prov">·</span><span class="clip">Клип</span>`);
    parts.push(`<span class="prov">·</span><span class="prov">${esc(s.now_playing.provider || 'Медиа')}</span>`);
    subEl.innerHTML = parts.join('');
    const ratio = dur > 0 ? Math.min(1, Math.max(0, s.elapsed_seconds / dur)) : 0;
    fillEl.style.transform = `scaleX(${ratio})`;
    fillEl.classList.toggle('is-paused', Boolean(s.player_paused));
  } else {
    dotEl.className = 'lamp';
    stateWrap.className = 'label-row';
    stateEl.textContent = 'Сейчас играет';
    timeEl.textContent = '--:-- / --:--';
    titleEl.textContent = 'Ничего не играет';
    titleEl.className = 'np-title is-idle';
    subEl.textContent = s.queue.length ? 'Загрузка следующего трека...' : 'Фоновая музыка активна';
    fillEl.style.transform = 'scaleX(0)';
    fillEl.classList.remove('is-paused');
  }

  if (!volDragging && typeof s.player_volume === 'number' && s.player_volume > 0) {
    const v = Math.min(100, Math.max(5, Math.round(s.player_volume)));
    volSlider.value = String(v);
    volVal.textContent = `${v}%`;
  }

  const closeQBtn = document.getElementById('close-q-btn');
  if (s.queue_closed) {
    closeQBtn.textContent = 'Открыть приём';
    closeQBtn.className = 'btn btn--selected btn--compact';
  } else {
    closeQBtn.textContent = 'Закрыть приём';
    closeQBtn.className = 'btn btn--ghost btn--compact';
  }

  const qCount = document.getElementById('q-count');
  qCount.textContent = String(s.queue.length);
  qCount.className = s.queue.length ? 'count has-items' : 'count';

  const qList = document.getElementById('q-list');
  const lastIdx = s.queue.length - 1;
  qList.innerHTML = s.queue.length
    ? s.queue.map((t, i) => {
        const idx = String(i + 1).padStart(2, '0');
        const metaClip = t.with_clip ? '<span class="clip-tag">Клип</span> · ' : '';
        const upDis = i === 0 ? ' disabled' : '';
        const dnDis = i === lastIdx ? ' disabled' : '';
        return `<li class="queue-item">` +
          `<span class="queue-idx">${idx}</span>` +
          `<div class="queue-body">` +
            `<span class="queue-track" title="${esc(t.title)}">${esc(t.title)}</span>` +
            `<span class="queue-meta">${metaClip}@${esc(t.requester)}</span>` +
          `</div>` +
          `<span class="queue-actions">` +
            `<button type="button" class="queue-btn" title="Играть следующим" onclick="post('/api/queue/promote/${i}')"${upDis}>#1</button>` +
            `<button type="button" class="queue-btn" title="Выше" onclick="moveItem(${i}, ${i - 1})"${upDis}>&uarr;</button>` +
            `<button type="button" class="queue-btn" title="Ниже" onclick="moveItem(${i}, ${i + 1})"${dnDis}>&darr;</button>` +
            `<button type="button" class="queue-btn queue-btn--rm" title="Удалить и вернуть баллы" onclick="post('/api/remove/${i}')">&times;</button>` +
          `</span>` +
          `</li>`;
      }).join('')
    : `<li class="queue-empty">${s.queue_closed ? 'Приём новых заказов закрыт' : 'Очередь пуста'}</li>`;
}
let dockBusy = false;
async function refresh() {
  if (dockBusy) return;
  dockBusy = true;
  try {
    const s = await (await fetch('/api/state')).json();
    renderState(s);
  } catch (e) {}
  finally { dockBusy = false; }
}
let sseConnected = false;
if (typeof EventSource !== 'undefined') {
  const es = new EventSource('/api/events');
  es.onopen = () => { sseConnected = true; };
  es.onmessage = (ev) => {
    try { renderState(JSON.parse(ev.data)); } catch (e) {}
  };
  es.onerror = () => { sseConnected = false; };
}
refresh();
setInterval(() => { if (!sseConnected) refresh(); }, 2500);
</script>
</body>
</html>"#;

pub(crate) const OVERLAY_HTML: &str = r#"<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>TMSbot · Оверлей</title>
<link rel="stylesheet" href="/fonts/fonts.css">
<style>
  :root {
    --surface-overlay: rgba(17, 17, 27, 0.93);
    --surface-control: #313244;
    --surface-control-hover: #45475a;
    --seam-strong: rgba(205, 214, 244, 0.16);
    --specular-top: rgba(205, 214, 244, 0.06);
    --text-primary: #cdd6f4;
    --text-secondary: #a6adc8;
    --text-dim: #7f849c;
    --accent: #89dceb;
    --soul: #cba6f7;
    --telemetry: #94e2d5;
    --warning: #f9e2af;
    --grad-beam: linear-gradient(90deg, #89dceb 0%, rgba(137, 220, 235, 0.56) 45%, rgba(203, 166, 247, 0.62) 80%, transparent 100%);
    --font-sans: 'Geologica', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    --font-mono: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, monospace;
    --ease: cubic-bezier(0.22, 1, 0.36, 1);
  }
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    background: transparent;
    overflow: hidden;
    padding: 16px;
    font-family: var(--font-sans);
    -webkit-font-smoothing: antialiased;
  }

  #card {
    position: relative;
    display: flex;
    flex-direction: column;
    gap: 12px;
    width: 440px;
    max-width: 100%;
    padding: 16px;
    border-radius: 0;
    background: var(--surface-overlay);
    border: 1px solid var(--seam-strong);
    box-shadow: inset 0 1px 0 var(--specular-top);
    color: var(--text-primary);
    opacity: 0;
    transform: translateY(8px);
    transition: opacity 200ms var(--ease), transform 200ms var(--ease);
    will-change: opacity, transform;
    user-select: none;
  }
  #card::before {
    content: "";
    position: absolute;
    top: 0;
    left: 0;
    right: 0;
    height: 1.5px;
    background: var(--grad-beam);
    pointer-events: none;
  }
  #card.show { opacity: 1; transform: translateY(0); }

  .hdr {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
  }
  .hdr-left {
    display: inline-flex;
    align-items: center;
    gap: 8px;
  }
  .hdr-right {
    display: inline-flex;
    align-items: center;
    gap: 8px;
    flex-shrink: 0;
  }
  .lamp {
    display: inline-block;
    width: 6px;
    height: 6px;
    border-radius: 0;
    background: var(--accent);
    flex-shrink: 0;
  }
  .lamp.is-paused { background: var(--warning); }

  .hdr-label {
    font-size: 12px;
    font-weight: 500;
    color: var(--accent);
  }
  .hdr-label.is-paused { color: var(--warning); }

  .spectrum {
    display: inline-flex;
    align-items: flex-end;
    gap: 2px;
    height: 14px;
    flex-shrink: 0;
  }
  .spectrum span {
    width: 2px;
    height: 100%;
    background: var(--surface-control-hover);
    transform-origin: bottom;
    transform: scaleY(0.18);
    transition: transform 200ms var(--ease), background-color 200ms var(--ease);
  }
  .spectrum.is-playing span {
    background: var(--accent);
    animation: eq-bar var(--d, 0.85s) ease-in-out infinite;
  }
  .spectrum.is-playing span:nth-child(3n) { background: var(--soul); }
  .spectrum.is-playing span:nth-child(4n) { background: var(--telemetry); }
  .spectrum span:nth-child(1) { --d: 0.72s; animation-delay: 0.04s; }
  .spectrum span:nth-child(2) { --d: 0.96s; animation-delay: 0.16s; }
  .spectrum span:nth-child(3) { --d: 0.64s; animation-delay: 0.25s; }
  .spectrum span:nth-child(4) { --d: 1.05s; animation-delay: 0.10s; }
  .spectrum span:nth-child(5) { --d: 0.78s; animation-delay: 0.30s; }
  .spectrum span:nth-child(6) { --d: 0.68s; animation-delay: 0.06s; }
  @keyframes eq-bar {
    0%   { transform: scaleY(0.18); }
    45%  { transform: scaleY(1); }
    100% { transform: scaleY(0.32); }
  }

  .timecode {
    font-family: var(--font-mono);
    font-size: 12px;
    font-weight: 600;
    color: var(--text-secondary);
    font-variant-numeric: tabular-nums;
  }

  .track { display: flex; flex-direction: column; gap: 4px; }
  .track.track-changed { animation: track-rise 280ms var(--ease) 1; }
  @keyframes track-rise {
    0% { opacity: 0.4; transform: translateY(4px); }
    100% { opacity: 1; transform: translateY(0); }
  }

  .title {
    font-size: 18px;
    font-weight: 600;
    letter-spacing: -0.015em;
    line-height: 1.25;
    color: var(--text-primary);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .meta {
    display: flex;
    align-items: center;
    gap: 4px;
    font-size: 12px;
    color: var(--text-dim);
    font-variant-numeric: tabular-nums;
  }
  .meta .req {
    font-family: var(--font-mono);
    color: var(--text-primary);
  }
  .meta .clip {
    color: var(--soul);
    font-weight: 500;
  }

  .prog {
    height: 3px;
    border-radius: 0;
    background: var(--surface-control);
    overflow: hidden;
  }
  .prog-fill {
    height: 100%;
    width: 100%;
    transform-origin: left center;
    transform: scaleX(0);
    background: var(--accent);
    transition: transform 360ms linear, background-color 200ms var(--ease);
  }
  .prog-fill.is-paused { background: var(--warning); }

  @media (prefers-reduced-motion: reduce) {
    #card, .prog-fill, .spectrum span { transition: none; }
    .track.track-changed { animation: none; }
    .spectrum.is-playing span { animation: none !important; transform: scaleY(0.55); }
  }
</style>
</head>
<body>
  <div id="card" role="status" aria-live="polite">
    <div class="hdr">
      <div class="hdr-left">
        <span id="dot" class="lamp" aria-hidden="true"></span>
        <span id="hdr-label" class="hdr-label">Сейчас играет</span>
      </div>
      <div class="hdr-right">
        <span id="spectrum" class="spectrum" aria-hidden="true"><span></span><span></span><span></span><span></span><span></span><span></span></span>
        <span id="timecode" class="timecode"></span>
      </div>
    </div>

    <div id="track" class="track">
      <div id="title" class="title"></div>
      <div id="meta" class="meta"></div>
    </div>

    <div class="prog"><div id="prog-fill" class="prog-fill"></div></div>
  </div>

<script>
let lastTrackKey = '';
function esc(s) { const d = document.createElement('div'); d.textContent = s || ''; return d.innerHTML; }
function fmtDur(sec) {
  if (typeof sec !== 'number' || !isFinite(sec) || sec < 0) return '';
  const m = Math.floor(sec / 60), s = Math.floor(sec % 60);
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}
function renderState(s) {
  const card = document.getElementById('card');
  const trackEl = document.getElementById('track');
  const dotEl = document.getElementById('dot');
  const labelEl = document.getElementById('hdr-label');
  const spectrumEl = document.getElementById('spectrum');
  const fillEl = document.getElementById('prog-fill');

  if (s.now_playing) {
    const key = `${s.now_playing.title}\u0000${s.now_playing.requester}\u0000${s.now_playing.provider}`;
    const changed = key !== lastTrackKey;
    lastTrackKey = key;

    const paused = Boolean(s.player_paused);
    dotEl.classList.toggle('is-paused', paused);
    labelEl.classList.toggle('is-paused', paused);
    labelEl.textContent = paused ? 'На паузе' : 'Сейчас играет';
    spectrumEl.classList.toggle('is-playing', !paused);

    const dur = s.now_playing.duration_seconds;
    const timeStr = dur ? `${fmtDur(s.elapsed_seconds)} / ${fmtDur(dur)}` : fmtDur(s.elapsed_seconds);
    document.getElementById('timecode').textContent = timeStr;

    document.getElementById('title').textContent = s.now_playing.title;

    const parts = [`<span class="req">@${esc(s.now_playing.requester)}</span>`];
    if (s.now_playing.with_clip) parts.push(`<span>·</span><span class="clip">Клип</span>`);
    if (s.now_playing.provider) parts.push(`<span>·</span><span>${esc(s.now_playing.provider)}</span>`);
    if (s.queue.length > 0) parts.push(`<span>·</span><span>в очереди ${s.queue.length}</span>`);
    document.getElementById('meta').innerHTML = parts.join('');

    const ratio = dur > 0 ? Math.min(1, Math.max(0, s.elapsed_seconds / dur)) : 0;
    fillEl.style.transform = `scaleX(${ratio})`;
    fillEl.classList.toggle('is-paused', paused);

    card.classList.add('show');

    if (changed) {
      trackEl.classList.remove('track-changed');
      void trackEl.offsetWidth;
      trackEl.classList.add('track-changed');
    }
  } else {
    lastTrackKey = '';
    spectrumEl.classList.remove('is-playing');
    card.classList.remove('show');
  }
}
let overlayBusy = false;
async function refresh() {
  if (overlayBusy) return;
  overlayBusy = true;
  try {
    const s = await (await fetch('/api/state')).json();
    renderState(s);
  } catch (e) {}
  finally { overlayBusy = false; }
}
let sseConnected = false;
if (typeof EventSource !== 'undefined') {
  const es = new EventSource('/api/events');
  es.onopen = () => { sseConnected = true; };
  es.onmessage = (ev) => {
    try { renderState(JSON.parse(ev.data)); } catch (e) {}
  };
  es.onerror = () => { sseConnected = false; };
}
refresh();
setInterval(() => { if (!sseConnected) refresh(); }, 2500);
</script>
</body>
</html>"#;

pub(crate) const CLIP_HTML: &str = r#"<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>TMSbot — Clip Player</title>
<style>
  * { box-sizing: border-box; margin: 0; padding: 0; }
  html, body {
    width: 100vw;
    height: 100vh;
    background: transparent;
    overflow: hidden;
  }
  #player {
    width: 100%;
    height: 100%;
    object-fit: contain;
    background: transparent;
    opacity: 0;
    transition: opacity 260ms ease;
    display: block;
  }
  #player.visible { opacity: 1; }
</style>
</head>
<body>
  <video id="player" autoplay playsinline></video>
<script>
const video = document.getElementById('player');
let currentSeq = 0;
let lastProgressSent = 0;
let reportedEndSeq = 0;
let lastDesiredPaused = false;
let retryCount = 0;
let pendingResumeAt = 0;

function postJson(url, payload) {
  fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  }).catch(() => {});
}

function unloadVideo() {
  currentSeq = 0;
  lastDesiredPaused = false;
  retryCount = 0;
  pendingResumeAt = 0;
  video.classList.remove('visible');
  video.pause();
  video.removeAttribute('src');
  video.load();
}

function reportError(message) {
  if (currentSeq > 0 && reportedEndSeq !== currentSeq) {
    reportedEndSeq = currentSeq;
    const seq = currentSeq;
    unloadVideo();
    postJson('/api/clip/error', { seq, message });
  }
}

function startPlayback(seq, attempt) {
  video.muted = false;
  video.src = `/api/clip/stream?v=${seq}&r=${attempt}`;
  video.classList.add('visible');
  const p = video.play();
  if (p && typeof p.catch === 'function') {
    p.catch((err) => {
      if (err && err.name === 'AbortError') return;
      reportError(`OBS video play failed (${err ? err.name : 'unknown'})`);
    });
  }
}

video.addEventListener('loadedmetadata', () => {
  if (pendingResumeAt > 0 && Number.isFinite(video.duration) && pendingResumeAt < video.duration) {
    try { video.currentTime = pendingResumeAt; } catch (e) {}
  }
  pendingResumeAt = 0;
});

video.addEventListener('ended', () => {
  if (currentSeq > 0 && reportedEndSeq !== currentSeq) {
    reportedEndSeq = currentSeq;
    const seq = currentSeq;
    unloadVideo();
    postJson('/api/clip/ended', { seq });
  }
});

video.addEventListener('error', () => {
  if (currentSeq <= 0 || reportedEndSeq === currentSeq) return;
  const code = video.error ? video.error.code : 0;
  // Single automatic retry for transient network errors (MEDIA_ERR_NETWORK = 2)
  if (code === 2 && retryCount < 1) {
    retryCount += 1;
    pendingResumeAt = Math.max(0, video.currentTime || 0);
    const seq = currentSeq;
    setTimeout(() => {
      if (currentSeq === seq && reportedEndSeq !== seq) {
        startPlayback(seq, retryCount);
      }
    }, 600);
    return;
  }
  reportError(`OBS video error (code ${code})`);
});

video.addEventListener('timeupdate', () => {
  if (currentSeq <= 0) return;
  const now = Date.now();
  if (now - lastProgressSent < 450) return;
  lastProgressSent = now;
  const dur = Number.isFinite(video.duration) && video.duration > 0 ? Math.floor(video.duration) : null;
  postJson('/api/clip/progress', {
    seq: currentSeq,
    elapsed_seconds: Math.max(0, Math.floor(video.currentTime || 0)),
    duration_seconds: dur,
    paused: video.paused,
  });
});

let clipPollBusy = false;
async function poll() {
  if (clipPollBusy) return;
  clipPollBusy = true;
  try {
    const s = await (await fetch('/api/clip/state', { cache: 'no-store' })).json();
    if (!s.clip_enabled || !s.active_seq) {
      if (currentSeq !== 0) unloadVideo();
      return;
    }

    const vol = Math.min(1, Math.max(0, (s.volume ?? 85) / 100));
    if (Math.abs(video.volume - vol) > 0.01) {
      video.volume = vol;
    }

    if (currentSeq !== s.active_seq) {
      currentSeq = s.active_seq;
      reportedEndSeq = 0;
      lastProgressSent = 0;
      lastDesiredPaused = Boolean(s.paused);
      retryCount = 0;
      pendingResumeAt = 0;
      video.volume = vol;
      startPlayback(currentSeq, 0);
      return;
    }

    const wantPaused = Boolean(s.paused);
    if (wantPaused && !video.paused) {
      video.pause();
    } else if (lastDesiredPaused && !wantPaused && !video.ended) {
      const p = video.play();
      if (p && typeof p.catch === 'function') {
        p.catch((err) => {
          if (err && err.name === 'AbortError') return;
          reportError(`OBS video resume failed (${err ? err.name : 'unknown'})`);
        });
      }
    }
    lastDesiredPaused = wantPaused;
  } catch (e) {}
  finally { clipPollBusy = false; }
}

poll();
setInterval(poll, 500);
</script>
</body>
</html>"#;
