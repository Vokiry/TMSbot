//! Embedded self-hosted fonts stylesheet and Studio Graphite HTML pages for OBS Dock,
//! Broadcast Overlay, and Clip Player (SSE real-time updates with polling fallback).

pub(crate) const FONTS_CSS: &str = r#"/* Self-hosted offline Cyrillic + Latin typography (2-family pairing) */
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
<title>TMSbot — OBS Dock</title>
<link rel="stylesheet" href="/fonts/fonts.css">
<style>
  :root {
    --deep: #0f0f10;
    --bg: #141415;
    --card: #19191b;
    --raised: #232325;
    --raised-hover: #2c2c30;
    --hairline: rgba(237, 237, 237, 0.08);
    --hairline-strong: rgba(237, 237, 237, 0.14);
    --text: #ededed;
    --secondary: #a1a1a6;
    --muted: #85858b;
    --ink: #111112;
    --accent: #67d5e8;
    --positive: #4cc38a;
    --warning: #e5b567;
    --danger: #e5484d;
    --font-sans: 'Geologica', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    --font-mono: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, monospace;
    --ease: cubic-bezier(0.22, 1, 0.36, 1);
  }
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  html, body { min-height: 100%; }
  body {
    background: var(--bg);
    color: var(--text);
    font-family: var(--font-sans);
    font-size: 13px;
    line-height: 1.45;
    padding: 12px;
    -webkit-font-smoothing: antialiased;
  }
  ::-webkit-scrollbar { width: 6px; height: 6px; }
  ::-webkit-scrollbar-track { background: transparent; }
  ::-webkit-scrollbar-thumb { background: var(--raised); border-radius: 3px; }
  ::-webkit-scrollbar-thumb:hover { background: var(--raised-hover); }

  .stack { display: flex; flex-direction: column; gap: 12px; }

  .topbar { display: flex; align-items: center; justify-content: space-between; gap: 8px; padding: 0 4px; }
  .brand-title { font-size: 15px; font-weight: 600; color: var(--text); }
  .status-group { display: inline-flex; align-items: center; gap: 8px; flex-wrap: wrap; }

  .pill {
    display: inline-flex; align-items: center; gap: 6px;
    height: 24px; padding: 0 8px; border-radius: 6px;
    background: var(--card); border: 1px solid var(--hairline);
    font-size: 12px; font-weight: 500; color: var(--secondary);
  }
  .pill--ok { color: var(--positive); border-color: rgba(76, 195, 138, 0.35); background: rgba(76, 195, 138, 0.10); }
  .pill--accent { color: var(--accent); border-color: rgba(103, 213, 232, 0.35); background: rgba(103, 213, 232, 0.10); }
  .pill--warn { color: var(--warning); border-color: rgba(229, 181, 103, 0.35); background: rgba(229, 181, 103, 0.10); }

  .dot { width: 6px; height: 6px; border-radius: 50%; background: var(--muted); flex-shrink: 0; }
  .dot--ok { background: var(--positive); }
  .dot--accent { background: var(--accent); }
  .dot--warn { background: var(--warning); }

  .card {
    background: var(--card);
    border: 1px solid var(--hairline);
    border-radius: 12px;
    padding: 16px;
    display: flex;
    flex-direction: column;
    gap: 12px;
  }

  .card-head { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  .label-row { display: inline-flex; align-items: center; gap: 8px; font-size: 12px; font-weight: 500; color: var(--secondary); }
  .timecode { font-family: var(--font-mono); font-size: 12px; font-weight: 600; color: var(--secondary); font-variant-numeric: tabular-nums; }

  .np-title { font-size: 15px; font-weight: 500; color: var(--text); line-height: 1.35; word-break: break-word; }
  .np-title.is-idle { color: var(--secondary); font-weight: 400; }
  .np-meta { margin-top: 4px; display: flex; flex-wrap: wrap; align-items: center; gap: 6px; font-size: 12px; color: var(--muted); font-variant-numeric: tabular-nums; }
  .np-meta .req { font-family: var(--font-mono); color: var(--secondary); }
  .np-meta .prov { font-family: var(--font-mono); color: var(--muted); }

  .prog { height: 4px; border-radius: 2px; background: var(--raised); overflow: hidden; }
  .prog-fill { height: 100%; width: 0%; border-radius: 2px; background: var(--accent); transition: width 360ms var(--ease); }
  .prog-fill.is-paused { background: var(--warning); }

  .actions { display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 8px; }
  .btn {
    display: inline-flex; align-items: center; justify-content: center;
    height: 32px; padding: 0 12px; border-radius: 8px;
    border: 1px solid var(--hairline); background: var(--raised);
    color: var(--text); font-family: var(--font-sans); font-size: 13px; font-weight: 500;
    cursor: pointer; box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.08);
    transition: background-color 150ms var(--ease), border-color 150ms var(--ease), color 150ms var(--ease), transform 120ms var(--ease);
  }
  .btn:hover { background: var(--raised-hover); border-color: var(--hairline-strong); }
  .btn:active { transform: scale(0.98); }
  .btn:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
  .btn--primary { background: var(--text); border-color: transparent; color: var(--ink); box-shadow: none; }
  .btn--primary:hover { background: #ffffff; }
  .btn--danger { background: var(--deep); border-color: rgba(229, 72, 77, 0.38); color: var(--danger); box-shadow: none; }
  .btn--danger:hover { background: rgba(229, 72, 77, 0.14); border-color: var(--danger); }
  .btn--ghost { background: transparent; border-color: var(--hairline); color: var(--secondary); box-shadow: none; }
  .btn--ghost:hover { background: var(--raised); border-color: var(--hairline-strong); color: var(--text); }
  .btn--selected { background: rgba(103, 213, 232, 0.12); border-color: rgba(103, 213, 232, 0.42); color: var(--accent); box-shadow: none; }
  .btn--selected:hover { background: rgba(103, 213, 232, 0.18); border-color: rgba(103, 213, 232, 0.55); }
  .btn--compact { height: 28px; padding: 0 10px; border-radius: 6px; font-size: 12px; }

  .vol-row { display: flex; align-items: center; gap: 10px; }
  .vol-label { font-size: 12px; color: var(--secondary); white-space: nowrap; }
  .vol-slider {
    -webkit-appearance: none; appearance: none;
    flex: 1; height: 4px; border-radius: 2px;
    background: var(--raised); outline: none; cursor: pointer;
  }
  .vol-slider::-webkit-slider-thumb {
    -webkit-appearance: none; appearance: none;
    width: 12px; height: 16px; border-radius: 4px;
    background: var(--text); border: 1px solid var(--bg); cursor: pointer;
  }
  .vol-slider::-webkit-slider-thumb:hover { background: #ffffff; }
  .vol-slider:focus-visible { outline: 2px solid var(--accent); outline-offset: 4px; }
  .vol-val { min-width: 36px; text-align: right; }

  .head-actions { display: inline-flex; align-items: center; gap: 6px; }

  .section-title { display: inline-flex; align-items: center; gap: 8px; font-size: 15px; font-weight: 500; color: var(--text); }
  .count { font-family: var(--font-mono); font-size: 12px; font-weight: 600; color: var(--muted); font-variant-numeric: tabular-nums; }
  .count.has-items { color: var(--accent); }

  .add-row { display: flex; gap: 8px; }
  .add-row input {
    flex: 1; min-width: 0; height: 32px; padding: 0 10px; border-radius: 8px;
    background: var(--deep); border: 1px solid var(--hairline);
    color: var(--text); font-family: var(--font-sans); font-size: 13px; outline: none;
    transition: border-color 150ms var(--ease);
  }
  .add-row input:focus { border-color: rgba(103, 213, 232, 0.45); }
  .add-row input::placeholder { color: var(--muted); }

  .queue-well { background: var(--deep); border: 1px solid var(--hairline); border-radius: 8px; max-height: 280px; overflow-y: auto; }
  .queue-list { list-style: none; }
  .queue-item {
    display: grid; grid-template-columns: 24px minmax(0, 1fr) auto auto;
    align-items: center; gap: 6px; min-height: 36px; padding: 4px 8px 4px 12px;
    border-bottom: 1px solid var(--hairline);
  }
  .queue-item:last-child { border-bottom: none; }
  .queue-idx { font-family: var(--font-mono); font-size: 12px; color: var(--muted); font-variant-numeric: tabular-nums; }
  .queue-item:first-child .queue-idx { color: var(--accent); }
  .queue-track { min-width: 0; font-size: 13px; color: var(--text); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .queue-meta { font-family: var(--font-mono); font-size: 12px; color: var(--muted); white-space: nowrap; }
  .queue-actions { display: inline-flex; align-items: center; gap: 2px; }
  .queue-btn {
    min-width: 24px; height: 24px; padding: 0 4px; border-radius: 6px; border: 1px solid transparent;
    background: transparent; color: var(--muted); font-family: var(--font-mono); font-size: 12px; cursor: pointer;
    transition: color 150ms var(--ease), background-color 150ms var(--ease);
  }
  .queue-btn:hover:not(:disabled) { color: var(--text); background: var(--raised); }
  .queue-btn:disabled { opacity: 0.3; cursor: default; }
  .queue-btn--rm { font-family: var(--font-sans); font-size: 14px; }
  .queue-btn--rm:hover:not(:disabled) { color: var(--danger); background: rgba(229, 72, 77, 0.14); }
  .queue-empty { padding: 16px 12px; font-size: 13px; color: var(--muted); text-align: center; }

  @media (prefers-reduced-motion: reduce) {
    .prog-fill, .btn, .add-row input, .queue-btn { transition: none; }
  }
</style>
</head>
<body>
  <div class="stack">
    <header class="topbar">
      <span class="brand-title">TMSbot</span>
      <div class="status-group">
        <span id="obs-badge" class="pill"><span class="dot"></span>OBS</span>
        <span id="status" class="pill"><span class="dot"></span>Ожидание</span>
      </div>
    </header>

    <section class="card">
      <div class="card-head">
        <span class="label-row"><span id="live-dot" class="dot"></span><span id="np-state">Сейчас играет</span></span>
        <span id="np-time" class="timecode">--:-- / --:--</span>
      </div>
      <div>
        <div id="np-title" class="np-title is-idle">Ничего не играет</div>
        <div id="np-sub" class="np-meta">Фоновая музыка активна</div>
      </div>
      <div class="prog"><div id="prog-fill" class="prog-fill"></div></div>
      <div class="actions">
        <button id="pause-btn" class="btn" onclick="post('/api/pause')">Пауза</button>
        <button class="btn btn--primary" onclick="post('/api/skip')">Пропустить</button>
        <button class="btn btn--danger" onclick="post('/api/ban')">В бан</button>
      </div>
      <div class="vol-row">
        <label class="vol-label" for="vol-slider">Громкость</label>
        <input id="vol-slider" class="vol-slider" type="range" min="5" max="100" value="85">
        <span id="vol-val" class="timecode vol-val">85%</span>
      </div>
    </section>

    <section class="card">
      <div class="card-head">
        <span class="section-title">Очередь заказов <span id="q-count" class="count">0</span></span>
        <div class="head-actions">
          <button id="close-q-btn" class="btn btn--ghost btn--compact" onclick="post('/api/queue/toggle-accepting')">Закрыть приём</button>
          <button class="btn btn--ghost btn--compact" onclick="post('/api/clear')">Очистить</button>
        </div>
      </div>
      <form class="add-row" onsubmit="addManual(event)">
        <input id="manual-input" type="text" placeholder="Ссылка или название трека">
        <button class="btn" type="submit">Добавить</button>
      </form>
      <div class="queue-well">
        <ul id="q-list" class="queue-list">
          <li class="queue-empty">Очередь пуста</li>
        </ul>
      </div>
    </section>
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
  obs.className = s.obs_connected ? 'pill pill--ok' : 'pill';
  obs.innerHTML = s.obs_connected ? '<span class="dot dot--ok"></span>OBS' : '<span class="dot"></span>OBS выкл';

  const badge = document.getElementById('status');
  if (s.paused_by_bot) {
    badge.className = 'pill pill--accent';
    badge.innerHTML = '<span class="dot dot--accent"></span>Фон на паузе';
  } else if (s.bot_running) {
    badge.className = 'pill pill--ok';
    badge.innerHTML = '<span class="dot dot--ok"></span>Активен';
  } else {
    badge.className = 'pill pill--warn';
    badge.innerHTML = '<span class="dot dot--warn"></span>Остановлен';
  }

  const dotEl = document.getElementById('live-dot');
  const stateEl = document.getElementById('np-state');
  const timeEl = document.getElementById('np-time');
  const titleEl = document.getElementById('np-title');
  const subEl = document.getElementById('np-sub');
  const fillEl = document.getElementById('prog-fill');
  const pauseBtn = document.getElementById('pause-btn');

  pauseBtn.textContent = s.player_paused ? 'Продолжить' : 'Пауза';

  if (s.now_playing) {
    dotEl.className = s.player_paused ? 'dot dot--warn' : 'dot dot--accent';
    stateEl.textContent = s.player_paused ? 'На паузе' : 'Сейчас играет';
    const dur = s.now_playing.duration_seconds;
    timeEl.textContent = dur ? `${fmtDur(s.elapsed_seconds)} / ${fmtDur(dur)}` : `${fmtDur(s.elapsed_seconds)} / --:--`;
    titleEl.textContent = s.now_playing.title;
    titleEl.className = 'np-title';
    const kind = s.now_playing.with_clip ? 'Клип · ' : '';
    subEl.innerHTML = `<span class="req">@${esc(s.now_playing.requester)}</span><span class="prov">·</span><span class="prov">${kind}${esc(s.now_playing.provider || 'Медиа')}</span>`;
    const pct = dur > 0 ? Math.min(100, (s.elapsed_seconds / dur) * 100) : 0;
    fillEl.style.width = `${pct}%`;
    fillEl.classList.toggle('is-paused', Boolean(s.player_paused));
  } else {
    dotEl.className = 'dot';
    stateEl.textContent = 'Сейчас играет';
    timeEl.textContent = '--:-- / --:--';
    titleEl.textContent = 'Ничего не играет';
    titleEl.className = 'np-title is-idle';
    subEl.textContent = s.queue.length ? 'Загрузка следующего трека...' : 'Фоновая музыка активна';
    fillEl.style.width = '0%';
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
        const prefix = t.with_clip ? 'Клип · ' : '';
        const upDis = i === 0 ? ' disabled' : '';
        const dnDis = i === lastIdx ? ' disabled' : '';
        return `<li class="queue-item">` +
          `<span class="queue-idx">${idx}</span>` +
          `<span class="queue-track" title="${esc(t.title)}">${prefix}${esc(t.title)}</span>` +
          `<span class="queue-meta">@${esc(t.requester)}</span>` +
          `<span class="queue-actions">` +
            `<button class="queue-btn" title="Играть следующим" onclick="post('/api/queue/promote/${i}')"${upDis}>#1</button>` +
            `<button class="queue-btn" title="Выше" onclick="moveItem(${i}, ${i - 1})"${upDis}>&uarr;</button>` +
            `<button class="queue-btn" title="Ниже" onclick="moveItem(${i}, ${i + 1})"${dnDis}>&darr;</button>` +
            `<button class="queue-btn queue-btn--rm" title="Удалить и вернуть баллы" onclick="post('/api/remove/${i}')">&times;</button>` +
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
<title>TMSbot — Broadcast Overlay</title>
<link rel="stylesheet" href="/fonts/fonts.css">
<style>
  :root {
    --overlay-bg: rgba(20, 20, 21, 0.94);
    --raised: #232325;
    --hairline: rgba(237, 237, 237, 0.10);
    --text: #ededed;
    --secondary: #a1a1a6;
    --muted: #85858b;
    --accent: #67d5e8;
    --warning: #e5b567;
    --font-sans: 'Geologica', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    --font-mono: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, monospace;
    --ease: cubic-bezier(0.22, 1, 0.36, 1);
  }
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  body { background: transparent; overflow: hidden; padding: 16px; font-family: var(--font-sans); -webkit-font-smoothing: antialiased; }

  #card {
    display: inline-flex;
    flex-direction: column;
    gap: 10px;
    min-width: 340px;
    max-width: 520px;
    padding: 16px 20px;
    border-radius: 12px;
    background: var(--overlay-bg);
    border: 1px solid var(--hairline);
    box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.08), 0 12px 28px rgba(0, 0, 0, 0.45);
    color: var(--text);
    opacity: 0;
    transform: translateY(8px);
    transition: opacity 320ms var(--ease), transform 320ms var(--ease);
    will-change: opacity, transform;
  }
  #card.show { opacity: 1; transform: translateY(0); }

  .hdr { display: flex; align-items: center; justify-content: space-between; gap: 16px; }
  .hdr-left { display: inline-flex; align-items: center; gap: 8px; }
  .dot { width: 6px; height: 6px; border-radius: 50%; background: var(--accent); flex-shrink: 0; }
  .dot.is-paused { background: var(--warning); }
  .hdr-label { font-size: 12px; font-weight: 500; color: var(--secondary); }
  .timecode { font-family: var(--font-mono); font-size: 12px; font-weight: 600; color: var(--secondary); font-variant-numeric: tabular-nums; }

  .track { display: flex; flex-direction: column; gap: 4px; }
  .track.track-changed { animation: track-rise 300ms var(--ease) 1; }
  @keyframes track-rise {
    0% { opacity: 0.4; transform: translateY(4px); }
    100% { opacity: 1; transform: translateY(0); }
  }

  .title {
    font-size: 16px; font-weight: 500; line-height: 1.3; color: var(--text);
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis; max-width: 480px;
  }
  .meta {
    display: flex; align-items: center; gap: 6px;
    font-size: 13px; color: var(--secondary); font-variant-numeric: tabular-nums;
  }
  .meta .req { font-family: var(--font-mono); font-size: 12px; color: var(--text); }
  .meta .muted { font-size: 12px; color: var(--muted); }
  .meta .sep { font-size: 12px; color: var(--muted); }

  .prog { height: 3px; border-radius: 2px; background: var(--raised); overflow: hidden; }
  .prog-fill { height: 100%; width: 0%; border-radius: 2px; background: var(--accent); transition: width 400ms linear; }
  .prog-fill.is-paused { background: var(--warning); }

  @media (prefers-reduced-motion: reduce) {
    #card, .prog-fill { transition: none; }
    .track.track-changed { animation: none; }
  }
</style>
</head>
<body>
  <div id="card" role="status" aria-live="polite">
    <div class="hdr">
      <div class="hdr-left">
        <span id="dot" class="dot" aria-hidden="true"></span>
        <span id="hdr-label" class="hdr-label">Сейчас играет</span>
      </div>
      <span id="timecode" class="timecode"></span>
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
  const fillEl = document.getElementById('prog-fill');

  if (s.now_playing) {
    const key = `${s.now_playing.title}\u0000${s.now_playing.requester}\u0000${s.now_playing.provider}`;
    const changed = key !== lastTrackKey;
    lastTrackKey = key;

    dotEl.classList.toggle('is-paused', Boolean(s.player_paused));
    document.getElementById('hdr-label').textContent = s.player_paused ? 'На паузе' : 'Сейчас играет';

    const dur = s.now_playing.duration_seconds;
    const timeStr = dur ? `${fmtDur(s.elapsed_seconds)} / ${fmtDur(dur)}` : fmtDur(s.elapsed_seconds);
    document.getElementById('timecode').textContent = timeStr;

    document.getElementById('title').textContent = s.now_playing.title;

    const parts = [`<span class="req">@${esc(s.now_playing.requester)}</span>`];
    if (s.now_playing.with_clip) parts.push(`<span class="sep">·</span><span class="muted">Клип</span>`);
    if (s.now_playing.provider) parts.push(`<span class="sep">·</span><span class="muted">${esc(s.now_playing.provider)}</span>`);
    if (s.queue.length > 0) parts.push(`<span class="sep">·</span><span class="muted">в очереди ${s.queue.length}</span>`);
    document.getElementById('meta').innerHTML = parts.join('');

    const pct = dur > 0 ? Math.min(100, (s.elapsed_seconds / dur) * 100) : 0;
    fillEl.style.width = `${pct}%`;
    fillEl.classList.toggle('is-paused', Boolean(s.player_paused));

    card.classList.add('show');

    if (changed) {
      trackEl.classList.remove('track-changed');
      void trackEl.offsetWidth;
      trackEl.classList.add('track-changed');
    }
  } else {
    lastTrackKey = '';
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

function postJson(url, payload) {
  fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  }).catch(() => {});
}

function unloadVideo() {
  currentSeq = 0;
  video.classList.remove('visible');
  video.pause();
  video.removeAttribute('src');
  video.load();
}

video.addEventListener('ended', () => {
  if (currentSeq > 0 && reportedEndSeq !== currentSeq) {
    reportedEndSeq = currentSeq;
    const seq = currentSeq;
    unloadVideo();
    postJson('/api/clip/ended', { seq });
  }
});

video.addEventListener('error', () => {
  if (currentSeq > 0 && reportedEndSeq !== currentSeq) {
    reportedEndSeq = currentSeq;
    const seq = currentSeq;
    const code = video.error ? video.error.code : 0;
    unloadVideo();
    postJson('/api/clip/error', { seq, message: `OBS video error (code ${code})` });
  }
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
      video.muted = false;
      video.volume = vol;
      video.src = `/api/clip/stream?v=${currentSeq}`;
      video.classList.add('visible');
      const p = video.play();
      if (p && typeof p.catch === 'function') {
        p.catch(() => {
          // Fallback only if previewed in a strict browser requiring muted autoplay
          video.muted = true;
          video.play().catch(() => {});
        });
      }
      return;
    }

    if (s.paused && !video.paused) {
      video.pause();
    } else if (!s.paused && video.paused && !video.ended) {
      video.play().catch(() => {});
    }
  } catch (e) {}
  finally { clipPollBusy = false; }
}

poll();
setInterval(poll, 500);
</script>
</body>
</html>"#;
