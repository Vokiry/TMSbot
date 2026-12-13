//! Lightweight local HTTP server (127.0.0.1:17455) serving OBS Custom Dock (`/dock`)
//! and transparent Now Playing Browser Source Overlay (`/overlay`) in Catppuccin Mocha style.

use axum::extract::State;
use axum::response::Html;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Serialize;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tracing::{info, warn};

pub const DEFAULT_HTTP_PORT: u16 = 17455;

#[derive(Debug, Clone, Serialize, Default)]
pub struct TrackSummary {
    pub title: String,
    pub requester: String,
    pub provider: String,
    pub duration_seconds: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct LiveSnapshot {
    pub bot_running: bool,
    pub obs_connected: bool,
    pub paused_by_bot: bool,
    pub now_playing: Option<TrackSummary>,
    pub queue: Vec<TrackSummary>,
}

#[derive(Debug, Clone, Copy)]
pub enum ControlCommand {
    Skip,
    ClearQueue,
}

#[derive(Clone)]
pub struct WebState {
    pub snapshot: Arc<Mutex<LiveSnapshot>>,
    pub cmd_tx: mpsc::UnboundedSender<ControlCommand>,
}

pub async fn start_web_server(port: u16, state: WebState) {
    let app = Router::new()
        .route("/dock", get(dock_page))
        .route("/overlay", get(overlay_page))
        .route("/api/state", get(api_state))
        .route("/api/skip", post(api_skip))
        .route("/api/clear", post(api_clear))
        .with_state(state);

    let addr = format!("127.0.0.1:{port}");
    match tokio::net::TcpListener::bind(&addr).await {
        Ok(listener) => {
            info!("Локальный OBS Dock/Overlay сервер: http://{addr}/dock и http://{addr}/overlay");
            if let Err(err) = axum::serve(listener, app).await {
                warn!("Ошибка HTTP сервера OBS Dock/Overlay: {err}");
            }
        }
        Err(err) => {
            warn!("Не удалось запустить HTTP сервер на {addr}: {err}");
        }
    }
}

async fn api_state(State(st): State<WebState>) -> Json<LiveSnapshot> {
    let snap = st.snapshot.lock().unwrap().clone();
    Json(snap)
}

async fn api_skip(State(st): State<WebState>) -> Json<serde_json::Value> {
    let _ = st.cmd_tx.send(ControlCommand::Skip);
    Json(serde_json::json!({ "ok": true }))
}

async fn api_clear(State(st): State<WebState>) -> Json<serde_json::Value> {
    let _ = st.cmd_tx.send(ControlCommand::ClearQueue);
    Json(serde_json::json!({ "ok": true }))
}

async fn dock_page() -> Html<&'static str> {
    Html(DOCK_HTML)
}

async fn overlay_page() -> Html<&'static str> {
    Html(OVERLAY_HTML)
}

const DOCK_HTML: &str = r#"<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Twitch Music Stack — OBS Dock</title>
<style>
  :root { --base:#1e1e2e; --mantle:#181825; --surface:#313244; --text:#cdd6f4; --sub:#a6adc8; --mauve:#cba6f7; --green:#a6e3a1; --red:#f38ba8; }
  * { box-sizing:border-box; margin:0; padding:0; font-family:system-ui,-apple-system,Segoe UI,sans-serif; }
  body { background:var(--base); color:var(--text); padding:10px; font-size:13px; }
  .card { background:var(--mantle); border:1px solid var(--surface); border-radius:8px; padding:10px; margin-bottom:10px; }
  .row { display:flex; align-items:center; justify-content:space-between; gap:8px; }
  .badge { font-size:11px; padding:2px 8px; border-radius:999px; background:var(--surface); color:var(--sub); }
  .badge.on { background:#2a223d; color:var(--mauve); }
  .title { font-weight:600; margin:6px 0 2px; word-break:break-word; }
  .sub { color:var(--sub); font-size:11px; }
  button { background:var(--surface); color:var(--text); border:none; border-radius:6px; padding:6px 10px; cursor:pointer; font-weight:600; font-size:12px; }
  button.primary { background:var(--mauve); color:#11111b; }
  button.danger { background:#3b202b; color:var(--red); }
  button:hover { opacity:.9; }
  ul { list-style:none; margin-top:8px; }
  li { padding:6px 0; border-top:1px solid var(--surface); display:flex; justify-content:space-between; gap:8px; }
</style>
</head>
<body>
  <div class="card">
    <div class="row">
      <strong>Сейчас играет</strong>
      <span id="status" class="badge">Ожидание</span>
    </div>
    <div id="np-title" class="title">Ничего не играет</div>
    <div id="np-sub" class="sub">Очередь пуста</div>
    <div class="row" style="margin-top:10px">
      <button class="primary" onclick="post('/api/skip')">⏭ Пропустить</button>
      <button class="danger" onclick="post('/api/clear')">🗑 Очистить</button>
    </div>
  </div>
  <div class="card">
    <div class="row">
      <strong>Очередь</strong>
      <span id="q-count" class="badge">0</span>
    </div>
    <ul id="q-list"></ul>
  </div>
<script>
async function post(url){ try{ await fetch(url,{method:'POST'}); refresh(); }catch(e){} }
function esc(s){ const d=document.createElement('div'); d.textContent=s||''; return d.innerHTML; }
async function refresh(){
  try {
    const s = await (await fetch('/api/state')).json();
    const badge = document.getElementById('status');
    badge.textContent = s.bot_running ? (s.paused_by_bot ? 'Фон на паузе' : 'Бот активен') : 'Бот выключен';
    badge.className = 'badge' + (s.bot_running ? ' on' : '');
    if (s.now_playing) {
      document.getElementById('np-title').textContent = s.now_playing.title;
      document.getElementById('np-sub').textContent = 'Заказал: ' + s.now_playing.requester + ' · ' + s.now_playing.provider;
    } else {
      document.getElementById('np-title').textContent = 'Ничего не играет';
      document.getElementById('np-sub').textContent = s.queue.length ? 'Загрузка следующего трека...' : 'Фоновая музыка активна';
    }
    document.getElementById('q-count').textContent = String(s.queue.length);
    document.getElementById('q-list').innerHTML = s.queue.length
      ? s.queue.map((t,i)=>`<li><span>#${i+1} ${esc(t.title)}</span><span class="sub">${esc(t.requester)}</span></li>`).join('')
      : '<li class="sub">Очередь пуста</li>';
  } catch(e) {}
}
refresh(); setInterval(refresh, 1500);
</script>
</body>
</html>"#;

const OVERLAY_HTML: &str = r#"<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<title>Twitch Music Stack — Overlay</title>
<style>
  * { box-sizing:border-box; margin:0; padding:0; font-family:system-ui,-apple-system,Segoe UI,sans-serif; }
  body { background:transparent; overflow:hidden; padding:12px; }
  #pill {
    display:inline-flex; align-items:center; gap:12px; max-width:520px;
    background:rgba(24,24,37,0.92); border:1px solid #cba6f7; border-radius:14px;
    padding:10px 16px; color:#cdd6f4; box-shadow:0 8px 24px rgba(0,0,0,0.45);
    opacity:0; transform:translateY(10px); transition:opacity .35s ease, transform .35s ease;
  }
  #pill.show { opacity:1; transform:translateY(0); }
  .dot { width:10px; height:10px; border-radius:50%; background:#cba6f7; flex-shrink:0; animation:pulse 1.6s infinite; }
  @keyframes pulse { 0%,100%{transform:scale(1);opacity:1} 50%{transform:scale(1.35);opacity:.6} }
  .title { font-size:15px; font-weight:700; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; max-width:440px; }
  .sub { font-size:12px; color:#a6adc8; margin-top:2px; }
</style>
</head>
<body>
  <div id="pill">
    <div class="dot"></div>
    <div>
      <div id="title" class="title"></div>
      <div id="sub" class="sub"></div>
    </div>
  </div>
<script>
async function refresh(){
  try {
    const s = await (await fetch('/api/state')).json();
    const pill = document.getElementById('pill');
    if (s.now_playing) {
      document.getElementById('title').textContent = s.now_playing.title;
      const q = s.queue.length ? ` · в очереди: ${s.queue.length}` : '';
      document.getElementById('sub').textContent = `Заказ от ${s.now_playing.requester} (${s.now_playing.provider})${q}`;
      pill.classList.add('show');
    } else {
      pill.classList.remove('show');
    }
  } catch(e) {}
}
refresh(); setInterval(refresh, 1500);
</script>
</body>
</html>"#;
