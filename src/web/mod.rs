//! Lightweight local HTTP server (`localhost:17455` on both `127.0.0.1` and `[::1]`) serving:
//! - OAuth 2.0 PKCE callback (`/auth/callback`)
//! - OBS Custom Dock (`/dock`) with live progress, pause/skip/ban, manual add, and per-track remove
//! - Transparent Broadcast Now Playing Overlay (`/overlay`) with live progress bar
//! - Optional OBS Browser Source Video Clip Player (`/clip` + `/api/clip/stream`)
//! - Self-hosted offline Cyrillic+Latin fonts (`/fonts/*`) in Swiss Obsidian × Glacial Harmony

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

pub const DEFAULT_HTTP_PORT: u16 = 17455;

#[derive(Debug, Clone, Serialize, Default)]
pub struct TrackSummary {
    pub title: String,
    pub url: String,
    pub requester: String,
    pub provider: String,
    pub duration_seconds: Option<u64>,
    pub with_clip: bool,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct LiveSnapshot {
    pub bot_running: bool,
    pub obs_connected: bool,
    pub paused_by_bot: bool,
    pub player_paused: bool,
    pub elapsed_seconds: u64,
    pub now_playing: Option<TrackSummary>,
    pub queue: Vec<TrackSummary>,
}

#[derive(Debug, Clone)]
pub enum ControlCommand {
    Skip,
    TogglePause,
    SetVolume(u8),
    RemoveAt(usize),
    ClearQueue,
    AddManual(String),
    BanCurrent,
    SyncReward {
        title: String,
        cost: u32,
        for_clip: bool,
    },
    SelectReward {
        reward_id: String,
        title: String,
        cost: u32,
        manageable: bool,
        for_clip: bool,
    },
    UpdateChatRules {
        enable_chat_commands: bool,
        sr_command: String,
        sr_clip_command: String,
        sr_whitelist_only: bool,
        sr_whitelist: Vec<String>,
    },
    SetClipEnabled(bool),
}

#[derive(Debug, Clone)]
pub struct ActiveClipStream {
    pub seq: u64,
    pub stream_url: String,
    pub headers: HashMap<String, String>,
    pub content_type: String,
    pub proxy_url: Option<String>,
}

#[derive(Debug, Clone)]
pub enum ClipEvent {
    Progress {
        seq: u64,
        elapsed_seconds: u64,
        duration_seconds: Option<u64>,
        paused: bool,
    },
    Ended {
        seq: u64,
    },
    Error {
        seq: u64,
        message: String,
    },
}

#[derive(Default)]
pub struct ClipHub {
    pub clip_enabled: bool,
    pub last_heartbeat: Option<Instant>,
    pub seq_counter: u64,
    pub active: Option<ActiveClipStream>,
    pub desired_paused: bool,
    pub desired_volume: u8,
    pub event_tx: Option<mpsc::UnboundedSender<ClipEvent>>,
}

impl ClipHub {
    pub fn new(clip_enabled: bool, initial_volume: u8) -> Self {
        Self {
            clip_enabled,
            desired_volume: initial_volume.clamp(5, 100),
            ..Self::default()
        }
    }

    pub fn is_client_connected(&self) -> bool {
        self.last_heartbeat
            .is_some_and(|t| t.elapsed() <= Duration::from_secs(5))
    }

    pub fn start_clip(
        &mut self,
        stream_url: String,
        headers: HashMap<String, String>,
        content_type: String,
        proxy_url: Option<String>,
        volume: u8,
        event_tx: mpsc::UnboundedSender<ClipEvent>,
    ) -> u64 {
        self.seq_counter += 1;
        let seq = self.seq_counter;
        self.desired_paused = false;
        self.desired_volume = volume.clamp(5, 100);
        self.active = Some(ActiveClipStream {
            seq,
            stream_url,
            headers,
            content_type,
            proxy_url,
        });
        self.event_tx = Some(event_tx);
        seq
    }

    pub fn clear_clip(&mut self, seq: u64) {
        if self.active.as_ref().is_some_and(|a| a.seq == seq) {
            self.active = None;
            self.event_tx = None;
            self.desired_paused = false;
        }
    }

    pub fn clear_any(&mut self) {
        self.active = None;
        self.event_tx = None;
        self.desired_paused = false;
    }
}

#[derive(Debug, Clone)]
pub struct OAuthCallbackResult {
    pub code: Option<String>,
    pub state: Option<String>,
    pub error: Option<String>,
}

pub type PendingOAuthSlot = Arc<Mutex<Option<oneshot::Sender<OAuthCallbackResult>>>>;

#[derive(Clone)]
pub struct WebState {
    pub snapshot: Arc<Mutex<LiveSnapshot>>,
    pub clip_hub: Arc<Mutex<ClipHub>>,
    pub cmd_tx: mpsc::UnboundedSender<ControlCommand>,
    pub focus_tx: mpsc::UnboundedSender<()>,
    pub oauth_slot: PendingOAuthSlot,
}

#[derive(Deserialize)]
struct OAuthQuery {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
    error_description: Option<String>,
}

#[derive(Deserialize)]
struct AddTrackBody {
    query: String,
}

#[derive(Deserialize)]
struct ClipStreamQuery {
    v: Option<u64>,
}

#[derive(Serialize)]
struct ClipClientState {
    clip_enabled: bool,
    active_seq: u64,
    paused: bool,
    volume: u8,
}

#[derive(Deserialize)]
struct ClipProgressBody {
    seq: u64,
    elapsed_seconds: u64,
    duration_seconds: Option<u64>,
    paused: bool,
}

#[derive(Deserialize)]
struct ClipSeqBody {
    seq: u64,
}

#[derive(Deserialize)]
struct ClipErrorBody {
    seq: u64,
    message: String,
}

pub fn build_router(state: WebState) -> Router {
    Router::new()
        .route("/auth/callback", get(oauth_callback))
        .route("/dock", get(dock_page))
        .route("/overlay", get(overlay_page))
        .route("/clip", get(clip_page))
        .route("/fonts/fonts.css", get(fonts_css))
        .route("/fonts/{name}", get(font_file))
        .route("/api/ping", get(api_ping))
        .route("/api/focus", post(api_focus))
        .route("/api/state", get(api_state))
        .route("/api/clip/state", get(api_clip_state))
        .route("/api/clip/stream", get(api_clip_stream))
        .route("/api/clip/progress", post(api_clip_progress))
        .route("/api/clip/ended", post(api_clip_ended))
        .route("/api/clip/error", post(api_clip_error))
        .route("/api/skip", post(api_skip))
        .route("/api/pause", post(api_pause))
        .route("/api/ban", post(api_ban))
        .route("/api/clear", post(api_clear))
        .route("/api/remove/{idx}", post(api_remove))
        .route("/api/add", post(api_add))
        .with_state(state)
}

/// Bind on `127.0.0.1:port` and (best-effort) `[::1]:port` so `http://localhost:port` works
/// reliably regardless of whether the OS resolves `localhost` to IPv4 or IPv6 first.
pub async fn start_web_server(port: u16, state: WebState) {
    let app_v4 = build_router(state.clone());
    let app_v6 = build_router(state);

    // Best-effort IPv6 loopback listener (helps Windows browsers resolving localhost -> ::1)
    let addr_v6 = format!("[::1]:{port}");
    if let Ok(listener_v6) = tokio::net::TcpListener::bind(&addr_v6).await {
        tokio::spawn(async move {
            let _ = axum::serve(listener_v6, app_v6).await;
        });
    }

    let addr_v4 = format!("127.0.0.1:{port}");
    match tokio::net::TcpListener::bind(&addr_v4).await {
        Ok(listener) => {
            info!(
                "Локальный сервер запущен: http://localhost:{port}/dock, /overlay, /auth/callback"
            );
            if let Err(err) = axum::serve(listener, app_v4).await {
                warn!("Ошибка HTTP сервера OBS Dock/Overlay: {err}");
            }
        }
        Err(err) => {
            warn!("Не удалось запустить HTTP сервер на {addr_v4}: {err}");
        }
    }
}

async fn oauth_callback(State(st): State<WebState>, Query(q): Query<OAuthQuery>) -> Html<String> {
    let err_msg = q
        .error_description
        .clone()
        .or_else(|| q.error.clone());
    let ok = q.code.is_some() && err_msg.is_none();

    let delivered = if let Some(tx) = st.oauth_slot.lock().unwrap().take() {
        tx.send(OAuthCallbackResult {
            code: q.code,
            state: q.state,
            error: err_msg.clone(),
        })
        .is_ok()
    } else {
        false
    };

    let (badge, accent, title, desc) = if ok && delivered {
        (
            "AUTH OK",
            "#a6e3a1",
            "Авторизация Twitch завершена",
            "Токен получен и сохранён. Эту вкладку можно закрыть и вернуться в TMSbot.",
        )
    } else if ok {
        (
            "AUTH WARNING",
            "#f9e2af",
            "Коллбэк не доставлен в активное окно",
            "Окно входа TMSbot не ожидало этот ответ (возможно, была открыта старая копия в трее или сессия устарела). Закройте лишние копии TMSbot и нажмите «Войти через Twitch» ещё раз.",
        )
    } else {
        (
            "AUTH ERROR",
            "#f38ba8",
            "Авторизация отклонена",
            err_msg.as_deref().unwrap_or("Код авторизации не получен."),
        )
    };

    Html(format!(
        r#"<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<title>TMSbot — OAuth</title>
<link rel="stylesheet" href="/fonts/fonts.css">
<style>
  * {{ box-sizing:border-box; margin:0; padding:0; border-radius:0; }}
  body {{ background:#11111b; color:#cdd6f4; font-family:'Geologica',sans-serif; min-height:100vh; display:grid; place-items:center; padding:24px; }}
  .box {{ position:relative; max-width:460px; width:100%; background:#181825; border:1px solid rgba(205,214,244,0.19); padding:24px; }}
  .box::before {{ content:""; position:absolute; top:0; left:0; right:0; height:2px; background:linear-gradient(90deg,#89dceb,#74c7ec 45%,#cba6f7 80%,transparent); }}
  .tag {{ display:inline-block; font-family:'JetBrains Mono',monospace; font-size:11px; font-weight:700; letter-spacing:.07em; padding:3px 8px; border:1px solid {accent}; color:{accent}; background:#0b0b13; margin-bottom:14px; }}
  h1 {{ font-size:20px; font-weight:700; margin-bottom:8px; }}
  p {{ color:#a6adc8; font-size:14px; line-height:1.5; }}
</style>
</head>
<body>
  <div class="box">
    <div class="tag">[ {badge} ]</div>
    <h1>{title}</h1>
    <p>{desc}</p>
  </div>
</body>
</html>"#
    ))
}

async fn api_ping() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "app": "tmsbot",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

async fn api_focus(State(st): State<WebState>) -> Json<serde_json::Value> {
    let _ = st.focus_tx.send(());
    Json(serde_json::json!({ "ok": true }))
}

async fn api_state(State(st): State<WebState>) -> Json<LiveSnapshot> {
    let snap = st.snapshot.lock().unwrap().clone();
    Json(snap)
}

async fn api_skip(State(st): State<WebState>) -> Json<serde_json::Value> {
    let _ = st.cmd_tx.send(ControlCommand::Skip);
    Json(serde_json::json!({ "ok": true }))
}

async fn api_pause(State(st): State<WebState>) -> Json<serde_json::Value> {
    let _ = st.cmd_tx.send(ControlCommand::TogglePause);
    Json(serde_json::json!({ "ok": true }))
}

async fn api_ban(State(st): State<WebState>) -> Json<serde_json::Value> {
    let _ = st.cmd_tx.send(ControlCommand::BanCurrent);
    Json(serde_json::json!({ "ok": true }))
}

async fn api_clear(State(st): State<WebState>) -> Json<serde_json::Value> {
    let _ = st.cmd_tx.send(ControlCommand::ClearQueue);
    Json(serde_json::json!({ "ok": true }))
}

async fn api_remove(State(st): State<WebState>, Path(idx): Path<usize>) -> Json<serde_json::Value> {
    let _ = st.cmd_tx.send(ControlCommand::RemoveAt(idx));
    Json(serde_json::json!({ "ok": true }))
}

async fn api_add(
    State(st): State<WebState>,
    Json(body): Json<AddTrackBody>,
) -> Json<serde_json::Value> {
    let q = body.query.trim().to_string();
    if !q.is_empty() {
        let _ = st.cmd_tx.send(ControlCommand::AddManual(q));
    }
    Json(serde_json::json!({ "ok": true }))
}

async fn dock_page() -> Html<&'static str> {
    Html(DOCK_HTML)
}

async fn overlay_page() -> Html<&'static str> {
    Html(OVERLAY_HTML)
}

async fn clip_page() -> Html<&'static str> {
    Html(CLIP_HTML)
}

async fn api_clip_state(State(st): State<WebState>) -> Json<ClipClientState> {
    let mut hub = st.clip_hub.lock().unwrap();
    hub.last_heartbeat = Some(Instant::now());
    let active_seq = if hub.clip_enabled {
        hub.active.as_ref().map_or(0, |a| a.seq)
    } else {
        0
    };
    Json(ClipClientState {
        clip_enabled: hub.clip_enabled,
        active_seq,
        paused: hub.desired_paused,
        volume: hub.desired_volume,
    })
}

async fn api_clip_progress(
    State(st): State<WebState>,
    Json(body): Json<ClipProgressBody>,
) -> StatusCode {
    let tx = {
        let mut hub = st.clip_hub.lock().unwrap();
        hub.last_heartbeat = Some(Instant::now());
        hub.event_tx.clone()
    };
    if let Some(tx) = tx {
        let _ = tx.send(ClipEvent::Progress {
            seq: body.seq,
            elapsed_seconds: body.elapsed_seconds,
            duration_seconds: body.duration_seconds,
            paused: body.paused,
        });
    }
    StatusCode::NO_CONTENT
}

async fn api_clip_ended(
    State(st): State<WebState>,
    Json(body): Json<ClipSeqBody>,
) -> StatusCode {
    let tx = {
        let mut hub = st.clip_hub.lock().unwrap();
        hub.last_heartbeat = Some(Instant::now());
        hub.event_tx.clone()
    };
    if let Some(tx) = tx {
        let _ = tx.send(ClipEvent::Ended { seq: body.seq });
    }
    StatusCode::NO_CONTENT
}

async fn api_clip_error(
    State(st): State<WebState>,
    Json(body): Json<ClipErrorBody>,
) -> StatusCode {
    let tx = {
        let mut hub = st.clip_hub.lock().unwrap();
        hub.last_heartbeat = Some(Instant::now());
        hub.event_tx.clone()
    };
    if let Some(tx) = tx {
        let _ = tx.send(ClipEvent::Error {
            seq: body.seq,
            message: body.message,
        });
    }
    StatusCode::NO_CONTENT
}

/// Range-capable HTTP stream proxy feeding `<video>` in OBS CEF through our RU proxy/TLS-Split.
async fn api_clip_stream(
    State(st): State<WebState>,
    Query(q): Query<ClipStreamQuery>,
    req_headers: HeaderMap,
) -> Response {
    let active = {
        let hub = st.clip_hub.lock().unwrap();
        if !hub.clip_enabled {
            return StatusCode::NO_CONTENT.into_response();
        }
        match hub.active.clone() {
            Some(a) if q.v.is_none_or(|seq| seq == a.seq) => a,
            _ => return StatusCode::NOT_FOUND.into_response(),
        }
    };

    let mut builder = reqwest::Client::builder().connect_timeout(Duration::from_secs(12));
    if let Some(ref proxy) = active.proxy_url {
        match reqwest::Proxy::all(proxy) {
            Ok(p) => builder = builder.proxy(p),
            Err(err) => warn!("Невалидный прокси для /api/clip/stream ({proxy}): {err}"),
        }
    } else {
        builder = builder.no_proxy();
    }

    let Ok(client) = builder.build() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };

    let mut upstream = client.get(&active.stream_url);
    for (k, v) in &active.headers {
        let lower = k.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "host" | "range" | "accept-encoding" | "connection" | "content-length"
        ) {
            continue;
        }
        upstream = upstream.header(k.as_str(), v.as_str());
    }
    if let Some(range) = req_headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        upstream = upstream.header(header::RANGE, range);
    }

    let resp = match upstream.send().await {
        Ok(r) => r,
        Err(err) => {
            debug!("Ошибка upstream /api/clip/stream: {err}");
            return StatusCode::BAD_GATEWAY.into_response();
        }
    };

    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::OK);
    let mut out_headers = HeaderMap::new();

    if let Some(ct) = resp.headers().get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok())
        && let Ok(val) = HeaderValue::from_str(ct)
    {
        out_headers.insert(header::CONTENT_TYPE, val);
    } else if let Ok(val) = HeaderValue::from_str(&active.content_type) {
        out_headers.insert(header::CONTENT_TYPE, val);
    }

    for name in [
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
    ] {
        if let Some(v) = resp.headers().get(&name).and_then(|v| v.to_str().ok())
            && let Ok(val) = HeaderValue::from_str(v)
            && let Ok(hname) = HeaderName::from_bytes(name.as_str().as_bytes())
        {
            out_headers.insert(hname, val);
        }
    }
    out_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));

    let body = Body::from_stream(resp.bytes_stream());
    (status, out_headers, body).into_response()
}

async fn fonts_css() -> Response {
    (
        [
            (header::CONTENT_TYPE, "text/css; charset=utf-8"),
            (header::CACHE_CONTROL, "public, max-age=86400"),
        ],
        FONTS_CSS,
    )
        .into_response()
}

async fn font_file(Path(name): Path<String>) -> Response {
    let bytes: Option<&'static [u8]> = match name.as_str() {
        "geologica-400-cyrillic.woff2" => {
            Some(include_bytes!("../../assets/fonts/geologica-400-cyrillic.woff2"))
        }
        "geologica-400-latin.woff2" => {
            Some(include_bytes!("../../assets/fonts/geologica-400-latin.woff2"))
        }
        "geologica-500-cyrillic.woff2" => {
            Some(include_bytes!("../../assets/fonts/geologica-500-cyrillic.woff2"))
        }
        "geologica-500-latin.woff2" => {
            Some(include_bytes!("../../assets/fonts/geologica-500-latin.woff2"))
        }
        "geologica-600-cyrillic.woff2" => {
            Some(include_bytes!("../../assets/fonts/geologica-600-cyrillic.woff2"))
        }
        "geologica-600-latin.woff2" => {
            Some(include_bytes!("../../assets/fonts/geologica-600-latin.woff2"))
        }
        "geologica-700-cyrillic.woff2" => {
            Some(include_bytes!("../../assets/fonts/geologica-700-cyrillic.woff2"))
        }
        "geologica-700-latin.woff2" => {
            Some(include_bytes!("../../assets/fonts/geologica-700-latin.woff2"))
        }
        "jetbrains-mono-400-cyrillic.woff2" => {
            Some(include_bytes!("../../assets/fonts/jetbrains-mono-400-cyrillic.woff2"))
        }
        "jetbrains-mono-400-latin.woff2" => {
            Some(include_bytes!("../../assets/fonts/jetbrains-mono-400-latin.woff2"))
        }
        "jetbrains-mono-600-cyrillic.woff2" => {
            Some(include_bytes!("../../assets/fonts/jetbrains-mono-600-cyrillic.woff2"))
        }
        "jetbrains-mono-600-latin.woff2" => {
            Some(include_bytes!("../../assets/fonts/jetbrains-mono-600-latin.woff2"))
        }
        "jetbrains-mono-700-cyrillic.woff2" => {
            Some(include_bytes!("../../assets/fonts/jetbrains-mono-700-cyrillic.woff2"))
        }
        "jetbrains-mono-700-latin.woff2" => {
            Some(include_bytes!("../../assets/fonts/jetbrains-mono-700-latin.woff2"))
        }
        "unbounded-600-cyrillic.woff2" => {
            Some(include_bytes!("../../assets/fonts/unbounded-600-cyrillic.woff2"))
        }
        "unbounded-600-latin.woff2" => {
            Some(include_bytes!("../../assets/fonts/unbounded-600-latin.woff2"))
        }
        "unbounded-700-cyrillic.woff2" => {
            Some(include_bytes!("../../assets/fonts/unbounded-700-cyrillic.woff2"))
        }
        "unbounded-700-latin.woff2" => {
            Some(include_bytes!("../../assets/fonts/unbounded-700-latin.woff2"))
        }
        _ => None,
    };

    match bytes {
        Some(data) => (
            [
                (header::CONTENT_TYPE, "font/woff2"),
                (header::CACHE_CONTROL, "public, max-age=86400"),
            ],
            data,
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

const FONTS_CSS: &str = r#"/* Self-hosted offline Cyrillic + Latin typography */
@font-face { font-family:'Geologica'; font-style:normal; font-weight:400; font-display:swap; src:url(/fonts/geologica-400-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'Geologica'; font-style:normal; font-weight:400; font-display:swap; src:url(/fonts/geologica-400-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
@font-face { font-family:'Geologica'; font-style:normal; font-weight:500; font-display:swap; src:url(/fonts/geologica-500-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'Geologica'; font-style:normal; font-weight:500; font-display:swap; src:url(/fonts/geologica-500-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
@font-face { font-family:'Geologica'; font-style:normal; font-weight:600; font-display:swap; src:url(/fonts/geologica-600-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'Geologica'; font-style:normal; font-weight:600; font-display:swap; src:url(/fonts/geologica-600-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
@font-face { font-family:'Geologica'; font-style:normal; font-weight:700; font-display:swap; src:url(/fonts/geologica-700-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'Geologica'; font-style:normal; font-weight:700; font-display:swap; src:url(/fonts/geologica-700-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
@font-face { font-family:'JetBrains Mono'; font-style:normal; font-weight:400; font-display:swap; src:url(/fonts/jetbrains-mono-400-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'JetBrains Mono'; font-style:normal; font-weight:400; font-display:swap; src:url(/fonts/jetbrains-mono-400-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
@font-face { font-family:'JetBrains Mono'; font-style:normal; font-weight:600; font-display:swap; src:url(/fonts/jetbrains-mono-600-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'JetBrains Mono'; font-style:normal; font-weight:600; font-display:swap; src:url(/fonts/jetbrains-mono-600-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
@font-face { font-family:'JetBrains Mono'; font-style:normal; font-weight:700; font-display:swap; src:url(/fonts/jetbrains-mono-700-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'JetBrains Mono'; font-style:normal; font-weight:700; font-display:swap; src:url(/fonts/jetbrains-mono-700-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
@font-face { font-family:'Unbounded'; font-style:normal; font-weight:600; font-display:swap; src:url(/fonts/unbounded-600-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'Unbounded'; font-style:normal; font-weight:600; font-display:swap; src:url(/fonts/unbounded-600-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
@font-face { font-family:'Unbounded'; font-style:normal; font-weight:700; font-display:swap; src:url(/fonts/unbounded-700-cyrillic.woff2) format('woff2'); unicode-range:U+0301,U+0400-045F,U+0490-0491,U+04B0-04B1,U+2116; }
@font-face { font-family:'Unbounded'; font-style:normal; font-weight:700; font-display:swap; src:url(/fonts/unbounded-700-latin.woff2) format('woff2'); unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+2000-206F,U+20AC,U+2122,U+2212,U+FEFF,U+FFFD; }
"#;

const DOCK_HTML: &str = r#"<!doctype html>
<html lang="ru" data-theme="glacial-harmony" data-density="cockpit">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>TMSbot — OBS Dock</title>
<link rel="stylesheet" href="/fonts/fonts.css">
<style>
  :root {
    --oled: #0b0b13;
    --canvas: #11111b;
    --panel: #181825;
    --elevated: #1e1e2e;
    --control: #313244;
    --control-hover: #45475a;
    --text: #cdd6f4;
    --sub1: #bac2de;
    --muted: #a6adc8;
    --dim: #7f849c;
    --faint: #6c7086;
    --ink: #11111b;
    --sky: #89dceb;
    --sapphire: #74c7ec;
    --mauve: #cba6f7;
    --teal: #94e2d5;
    --green: #a6e3a1;
    --yellow: #f9e2af;
    --red: #f38ba8;
    --seam: rgba(205, 214, 244, 0.095);
    --seam-strong: rgba(205, 214, 244, 0.19);
    --specular: rgba(205, 214, 244, 0.065);
    --shadow-oled: inset 0 2px 10px rgba(0, 0, 0, 0.72), 0 1px 0 rgba(205, 214, 244, 0.04);
    --font-sans: 'Geologica', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    --font-mono: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, monospace;
    --ease: cubic-bezier(0.33, 1, 0.68, 1);
  }
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; border-radius: 0; }
  html, body { height: 100%; }
  body {
    background: var(--canvas);
    color: var(--text);
    font-family: var(--font-sans);
    font-size: 13px;
    line-height: 1.4;
    padding: 10px;
    -webkit-font-smoothing: antialiased;
  }
  ::-webkit-scrollbar { width: 6px; height: 6px; }
  ::-webkit-scrollbar-track { background: var(--canvas); }
  ::-webkit-scrollbar-thumb { background: var(--control); border: 1px solid var(--seam); }
  ::-webkit-scrollbar-thumb:hover { background: var(--sky); }

  .frame { position: relative; border: 1px solid var(--seam-strong); background: var(--seam); display: grid; gap: 1px; }
  .cross { position: absolute; width: 11px; height: 11px; color: var(--dim); pointer-events: none; z-index: 10; transition: color 140ms var(--ease); }
  .cross--tl { top: -6px; left: -6px; }
  .cross--tr { top: -6px; right: -6px; }
  .cross--bl { bottom: -6px; left: -6px; }
  .cross--br { bottom: -6px; right: -6px; }
  .frame:hover > .cross--tl, .frame:hover > .cross--tr { color: var(--sky); }
  .frame:hover > .cross--bl, .frame:hover > .cross--br { color: var(--mauve); }

  .cell { position: relative; background: linear-gradient(180deg, #1b1b2a 0%, #151521 100%); box-shadow: inset 0 1px 0 var(--specular); padding: 12px; }
  .cell--header { background: var(--panel); padding: 10px 12px; display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  .brand { display: inline-flex; align-items: center; gap: 8px; min-width: 0; }
  .brand-title { font-family: var(--font-mono); font-size: 11px; font-weight: 700; letter-spacing: 0.07em; color: var(--text); white-space: nowrap; }
  .status-group { display: inline-flex; align-items: center; gap: 6px; flex-shrink: 0; }

  .tag { display: inline-flex; align-items: center; gap: 5px; padding: 2px 7px; font-family: var(--font-mono); font-size: 10px; font-weight: 600; letter-spacing: 0.06em; text-transform: uppercase; font-variant-numeric: tabular-nums; border: 1px solid var(--seam-strong); background: var(--oled); color: var(--muted); }
  .tag--ok { border-color: rgba(166, 227, 161, 0.45); background: rgba(166, 227, 161, 0.11); color: var(--green); }
  .tag--mauve { border-color: rgba(203, 166, 247, 0.45); background: rgba(203, 166, 247, 0.11); color: var(--mauve); }
  .tag--sky { border-color: rgba(137, 220, 235, 0.45); background: rgba(137, 220, 235, 0.10); color: var(--sky); }
  .tag--teal { border-color: rgba(148, 226, 213, 0.42); background: rgba(148, 226, 213, 0.10); color: var(--teal); }
  .tag--warn { border-color: rgba(249, 226, 175, 0.42); background: rgba(249, 226, 175, 0.10); color: var(--yellow); }

  .lamp { width: 6px; height: 6px; display: inline-block; background: var(--faint); flex-shrink: 0; }
  .lamp--ok { background: var(--green); }
  .lamp--mauve { background: var(--mauve); }
  .lamp--warn { background: var(--yellow); }

  .cell--hero {
    background:
      radial-gradient(ellipse 85% 65% at 15% 0%, rgba(137, 220, 235, 0.08), transparent 65%),
      radial-gradient(ellipse 65% 55% at 92% 100%, rgba(203, 166, 247, 0.06), transparent 65%),
      linear-gradient(180deg, #1e1e2e 0%, #161623 100%);
    box-shadow: inset 0 1px 0 rgba(205, 214, 244, 0.09);
  }
  .cell--hero::before {
    content: ""; position: absolute; top: 0; left: 0; right: 0; height: 1.5px;
    background: linear-gradient(90deg, var(--sky) 0%, rgba(137, 220, 235, 0.52) 45%, rgba(203, 166, 247, 0.58) 78%, transparent 100%);
    pointer-events: none;
  }

  .section-bar { display: flex; align-items: center; justify-content: space-between; gap: 8px; margin-bottom: 10px; }
  .mono-label { font-family: var(--font-mono); font-size: 10px; font-weight: 600; letter-spacing: 0.07em; text-transform: uppercase; color: var(--dim); }
  .mono-label b { color: var(--sky); font-weight: 600; }

  .oled { background: var(--oled); border: 1px solid var(--seam); box-shadow: var(--shadow-oled); padding: 10px 12px; }
  .np-head { display: flex; align-items: flex-start; justify-content: space-between; gap: 10px; }
  .np-title { font-family: var(--font-sans); font-size: 14px; font-weight: 700; color: var(--text); line-height: 1.3; word-break: break-word; }
  .np-title.is-idle { color: var(--muted); font-weight: 500; }
  .np-meta { margin-top: 6px; display: flex; flex-wrap: wrap; align-items: center; gap: 8px; font-family: var(--font-mono); font-size: 11px; color: var(--muted); font-variant-numeric: tabular-nums; }
  .np-meta .req { color: var(--sky); }
  .np-meta .dur { color: var(--teal); }
  .np-meta .sep { color: var(--faint); }

  .prog { margin-top: 8px; height: 3px; background: var(--control); overflow: hidden; }
  .prog-fill { height: 100%; width: 0%; background: linear-gradient(90deg, var(--sky), var(--mauve)); transition: width 400ms linear; }

  .eq { display: inline-flex; align-items: flex-end; gap: 2px; height: 16px; flex-shrink: 0; margin-top: 2px; }
  .eq span { width: 3px; height: 100%; background: var(--control-hover); transform-origin: bottom; transform: scaleY(0.18); transition: transform 220ms var(--ease), background 220ms ease; }
  .eq.is-playing span { background: var(--sky); animation: eq-bar var(--d, 0.85s) ease-in-out infinite; }
  .eq.is-playing span:nth-child(3n) { background: var(--mauve); }
  .eq.is-playing span:nth-child(4n) { background: var(--teal); }
  .eq span:nth-child(1) { --d: 0.72s; animation-delay: 0.04s; }
  .eq span:nth-child(2) { --d: 0.94s; animation-delay: 0.16s; }
  .eq span:nth-child(3) { --d: 0.66s; animation-delay: 0.24s; }
  .eq span:nth-child(4) { --d: 1.02s; animation-delay: 0.10s; }
  .eq span:nth-child(5) { --d: 0.78s; animation-delay: 0.28s; }
  @keyframes eq-bar { 0% { transform: scaleY(0.20); } 45% { transform: scaleY(1); } 100% { transform: scaleY(0.30); } }
  @media (prefers-reduced-motion: reduce) { .eq.is-playing span { animation: none; transform: scaleY(0.65); } }

  .actions { display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 6px; margin-top: 10px; }
  .btn { display: inline-flex; align-items: center; justify-content: center; gap: 5px; min-height: 30px; padding: 5px 8px; border: 1px solid var(--seam-strong); background: linear-gradient(180deg, rgba(49, 50, 68, 0.65) 0%, rgba(30, 30, 46, 0.88) 100%); color: var(--text); font-family: var(--font-mono); font-size: 10.5px; font-weight: 600; letter-spacing: 0.04em; text-transform: uppercase; cursor: pointer; box-shadow: inset 0 1px 0 var(--specular); transition: background 140ms var(--ease), border-color 140ms var(--ease), color 140ms var(--ease); }
  .btn:hover { border-color: rgba(137, 220, 235, 0.45); color: var(--sky); }
  .btn--ink { background: var(--text); border-color: var(--text); color: var(--ink); font-weight: 700; box-shadow: none; }
  .btn--ink:hover { background: var(--sky); border-color: var(--sky); color: var(--ink); }
  .btn--danger { background: var(--oled); border-color: rgba(243, 139, 168, 0.42); color: var(--red); box-shadow: none; }
  .btn--danger:hover { background: rgba(243, 139, 168, 0.14); border-color: var(--red); color: var(--red); }

  .add-row { display: flex; gap: 6px; margin-bottom: 10px; }
  .add-row input { flex: 1; min-width: 0; height: 30px; padding: 0 9px; background: var(--oled); border: 1px solid var(--seam-strong); color: var(--text); font-family: var(--font-sans); font-size: 12px; outline: none; }
  .add-row input:focus { border-color: var(--sky); }
  .add-row input::placeholder { color: var(--faint); }

  .queue-well { padding: 0; max-height: 280px; overflow-y: auto; }
  .queue-list { list-style: none; }
  .queue-item { display: grid; grid-template-columns: 26px minmax(0, 1fr) auto 24px; align-items: center; gap: 6px; padding: 7px 8px 7px 10px; border-bottom: 1px solid var(--seam); }
  .queue-item:last-child { border-bottom: none; }
  .queue-idx { font-family: var(--font-mono); font-size: 11px; font-weight: 600; color: var(--dim); font-variant-numeric: tabular-nums; }
  .queue-item:first-child .queue-idx { color: var(--sky); }
  .queue-track { min-width: 0; font-family: var(--font-sans); font-size: 12.5px; font-weight: 500; color: var(--sub1); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .queue-meta { font-family: var(--font-mono); font-size: 10.5px; color: var(--dim); font-variant-numeric: tabular-nums; white-space: nowrap; }
  .queue-rm { width: 22px; height: 22px; border: 1px solid transparent; background: transparent; color: var(--dim); font-family: var(--font-mono); font-size: 12px; cursor: pointer; }
  .queue-rm:hover { color: var(--red); border-color: rgba(243, 139, 168, 0.45); background: rgba(243, 139, 168, 0.12); }
  .queue-empty { padding: 14px 12px; font-family: var(--font-mono); font-size: 11px; color: var(--faint); text-align: center; }
</style>
</head>
<body>
  <div class="frame">
    <svg class="cross cross--tl" viewBox="0 0 11 11" aria-hidden="true"><path d="M5.5 0v11M0 5.5h11" stroke="currentColor" stroke-width="1"/></svg>
    <svg class="cross cross--tr" viewBox="0 0 11 11" aria-hidden="true"><path d="M5.5 0v11M0 5.5h11" stroke="currentColor" stroke-width="1"/></svg>
    <svg class="cross cross--bl" viewBox="0 0 11 11" aria-hidden="true"><path d="M5.5 0v11M0 5.5h11" stroke="currentColor" stroke-width="1"/></svg>
    <svg class="cross cross--br" viewBox="0 0 11 11" aria-hidden="true"><path d="M5.5 0v11M0 5.5h11" stroke="currentColor" stroke-width="1"/></svg>

    <header class="cell cell--header">
      <div class="brand">
        <span class="brand-title">TMSBOT</span>
      </div>
      <div class="status-group">
        <span id="obs-badge" class="tag"><span class="lamp"></span>OBS</span>
        <span id="status" class="tag"><span class="lamp"></span>ОЖИДАНИЕ</span>
      </div>
    </header>

    <section class="cell cell--hero">
      <div class="section-bar">
        <span class="mono-label"><b>01</b> // СЕЙЧАС ИГРАЕТ</span>
        <span id="np-provider" class="tag">IDLE</span>
      </div>
      <div class="oled">
        <div class="np-head">
          <div id="np-title" class="np-title is-idle">Ничего не играет</div>
          <div id="eq" class="eq" aria-hidden="true"><span></span><span></span><span></span><span></span><span></span></div>
        </div>
        <div id="np-sub" class="np-meta">Фоновая музыка активна</div>
        <div class="prog"><div id="prog-fill" class="prog-fill"></div></div>
      </div>
      <div class="actions">
        <button id="pause-btn" class="btn" onclick="post('/api/pause')">ПАУЗА</button>
        <button class="btn btn--ink" onclick="post('/api/skip')">СКИП</button>
        <button class="btn btn--danger" onclick="post('/api/ban')">БАН ТРЕКА</button>
      </div>
    </section>

    <section class="cell">
      <div class="section-bar">
        <span class="mono-label"><b>02</b> // ОЧЕРЕДЬ ЗАКАЗОВ</span>
        <div style="display:flex;gap:6px;align-items:center">
          <span id="q-count" class="tag">0</span>
          <button class="btn btn--danger" style="min-height:22px;padding:2px 7px;font-size:10px" onclick="post('/api/clear')">ОЧИСТИТЬ</button>
        </div>
      </div>
      <form class="add-row" onsubmit="addManual(event)">
        <input id="manual-input" type="text" placeholder="Ссылка (YT / VK / Rutube) или название...">
        <button class="btn" type="submit">+</button>
      </form>
      <div class="oled queue-well">
        <ul id="q-list" class="queue-list">
          <li class="queue-empty">Очередь пуста</li>
        </ul>
      </div>
    </section>
  </div>

<script>
async function post(url) {
  try { await fetch(url, { method: 'POST' }); refresh(); } catch (e) {}
}
async function addManual(e) {
  e.preventDefault();
  const inp = document.getElementById('manual-input');
  const q = inp.value.trim();
  if (!q) return;
  inp.value = '';
  try {
    await fetch('/api/add', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ query: q }) });
    refresh();
  } catch (err) {}
}
function esc(s) { const d = document.createElement('div'); d.textContent = s || ''; return d.innerHTML; }
function fmtDur(sec) {
  if (typeof sec !== 'number' || !isFinite(sec) || sec < 0) return '';
  const m = Math.floor(sec / 60), s = Math.floor(sec % 60);
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}
async function refresh() {
  try {
    const s = await (await fetch('/api/state')).json();

    const obs = document.getElementById('obs-badge');
    obs.className = s.obs_connected ? 'tag tag--ok' : 'tag';
    obs.innerHTML = s.obs_connected ? '<span class="lamp lamp--ok"></span>OBS' : '<span class="lamp"></span>OBS OFF';

    const badge = document.getElementById('status');
    if (s.paused_by_bot) {
      badge.className = 'tag tag--mauve';
      badge.innerHTML = '<span class="lamp lamp--mauve"></span>ФОН НА ПАУЗЕ';
    } else if (s.bot_running) {
      badge.className = 'tag tag--ok';
      badge.innerHTML = '<span class="lamp lamp--ok"></span>БОТ АКТИВЕН';
    } else {
      badge.className = 'tag tag--warn';
      badge.innerHTML = '<span class="lamp lamp--warn"></span>ОСТАНОВЛЕН';
    }

    const titleEl = document.getElementById('np-title');
    const subEl = document.getElementById('np-sub');
    const provEl = document.getElementById('np-provider');
    const eqEl = document.getElementById('eq');
    const fillEl = document.getElementById('prog-fill');
    const pauseBtn = document.getElementById('pause-btn');

    pauseBtn.textContent = s.player_paused ? 'ПРОДОЛЖИТЬ' : 'ПАУЗА';

    if (s.now_playing) {
      titleEl.textContent = s.now_playing.title;
      titleEl.className = 'np-title';
      const dur = s.now_playing.duration_seconds;
      const timeStr = dur ? `${fmtDur(s.elapsed_seconds)} / ${fmtDur(dur)}` : fmtDur(s.elapsed_seconds);
      subEl.innerHTML = `<span>ЗАКАЗ:</span><span class="req">@${esc(s.now_playing.requester)}</span>` +
        (timeStr ? `<span class="sep">/</span><span class="dur">${timeStr}</span>` : '');
      provEl.textContent = (s.now_playing.with_clip ? 'CLIP · ' : '') + (s.now_playing.provider || 'MEDIA').toUpperCase();
      provEl.className = 'tag tag--teal';
      eqEl.classList.toggle('is-playing', !s.player_paused);
      const pct = dur > 0 ? Math.min(100, (s.elapsed_seconds / dur) * 100) : 0;
      fillEl.style.width = `${pct}%`;
    } else {
      titleEl.textContent = 'Ничего не играет';
      titleEl.className = 'np-title is-idle';
      subEl.textContent = s.queue.length ? 'Загрузка следующего трека...' : 'Фоновая музыка активна';
      provEl.textContent = 'IDLE';
      provEl.className = 'tag';
      eqEl.classList.remove('is-playing');
      fillEl.style.width = '0%';
    }

    const qCount = document.getElementById('q-count');
    qCount.textContent = String(s.queue.length);
    qCount.className = s.queue.length ? 'tag tag--sky' : 'tag';

    const qList = document.getElementById('q-list');
    qList.innerHTML = s.queue.length
      ? s.queue.map((t, i) => {
          const idx = String(i + 1).padStart(2, '0');
          return `<li class="queue-item">` +
            `<span class="queue-idx">#${idx}</span>` +
            `<span class="queue-track" title="${esc(t.title)}">${t.with_clip ? '[CLIP] ' : ''}${esc(t.title)}</span>` +
            `<span class="queue-meta">@${esc(t.requester)}</span>` +
            `<button class="queue-rm" title="Удалить и вернуть баллы" onclick="post('/api/remove/${i}')">&times;</button>` +
            `</li>`;
        }).join('')
      : '<li class="queue-empty">Очередь пуста — ожидание заказов</li>';
  } catch (e) {}
}
refresh();
setInterval(refresh, 1000);
</script>
</body>
</html>"#;

const OVERLAY_HTML: &str = r#"<!doctype html>
<html lang="ru" data-theme="glacial-harmony" data-density="broadcast">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>TMSbot — Broadcast Overlay</title>
<link rel="stylesheet" href="/fonts/fonts.css">
<style>
  :root {
    --oled: #0b0b13;
    --overlay-bg: rgba(17, 17, 27, 0.93);
    --control: #313244;
    --text: #cdd6f4;
    --muted: #a6adc8;
    --dim: #7f849c;
    --faint: #6c7086;
    --sky: #89dceb;
    --mauve: #cba6f7;
    --teal: #94e2d5;
    --seam: rgba(205, 214, 244, 0.10);
    --seam-strong: rgba(205, 214, 244, 0.20);
    --shadow-oled: inset 0 2px 10px rgba(0, 0, 0, 0.72), 0 1px 0 rgba(205, 214, 244, 0.04);
    --font-sans: 'Geologica', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    --font-mono: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, monospace;
    --ease: cubic-bezier(0.33, 1, 0.68, 1);
  }
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; border-radius: 0; }
  body { background: transparent; overflow: hidden; padding: 16px; font-family: var(--font-sans); -webkit-font-smoothing: antialiased; }

  #card {
    position: relative; display: inline-block; min-width: 340px; max-width: 540px;
    background: var(--overlay-bg); border: 1px solid var(--seam-strong);
    box-shadow: inset 0 1px 0 rgba(205, 214, 244, 0.08), 0 14px 34px rgba(5, 5, 11, 0.58);
    color: var(--text); opacity: 0; transform: translateY(10px);
    transition: opacity 280ms var(--ease), transform 280ms var(--ease);
    will-change: opacity, transform;
  }
  #card.show { opacity: 1; transform: translateY(0); }
  #card::before {
    content: ""; position: absolute; top: -1px; left: -1px; right: -1px; height: 1.5px;
    background: linear-gradient(90deg, var(--sky) 0%, rgba(137, 220, 235, 0.55) 45%, rgba(203, 166, 247, 0.62) 82%, transparent 100%);
    pointer-events: none;
  }

  .cross { position: absolute; width: 11px; height: 11px; color: var(--dim); pointer-events: none; transition: color 220ms var(--ease); }
  .cross--tl { top: -6px; left: -6px; }
  .cross--tr { top: -6px; right: -6px; }
  .cross--bl { bottom: -6px; left: -6px; }
  .cross--br { bottom: -6px; right: -6px; }
  #card.show > .cross--tl, #card.show > .cross--tr { color: var(--sky); }
  #card.show > .cross--bl, #card.show > .cross--br { color: var(--mauve); }

  .matrix { display: grid; gap: 1px; background: var(--seam); }
  .hdr { display: flex; align-items: center; justify-content: space-between; gap: 14px; padding: 7px 12px; background: rgba(24, 24, 37, 0.96); }
  .hdr-left { display: inline-flex; align-items: center; gap: 8px; }
  .lamp { width: 6px; height: 6px; background: var(--sky); box-shadow: 0 0 8px rgba(137, 220, 235, 0.45); flex-shrink: 0; }
  .hdr-label { font-family: var(--font-mono); font-size: 10px; font-weight: 600; letter-spacing: 0.08em; text-transform: uppercase; color: var(--dim); }
  .hdr-label b { color: var(--sky); font-weight: 600; }
  .hdr-right { display: inline-flex; align-items: center; gap: 6px; font-family: var(--font-mono); font-size: 10px; font-weight: 600; letter-spacing: 0.06em; text-transform: uppercase; font-variant-numeric: tabular-nums; }
  .chip { padding: 1px 6px; border: 1px solid rgba(148, 226, 213, 0.42); background: rgba(148, 226, 213, 0.10); color: var(--teal); }
  .chip--queue { border-color: rgba(203, 166, 247, 0.42); background: rgba(203, 166, 247, 0.10); color: var(--mauve); }
  .chip:empty { display: none; }

  .body-cell { padding: 10px 12px 12px; background: linear-gradient(180deg, rgba(30, 30, 46, 0.94) 0%, rgba(22, 22, 35, 0.96) 100%); }
  .oled { background: var(--oled); border: 1px solid var(--seam); border-left: 2px solid var(--sky); box-shadow: var(--shadow-oled); padding: 9px 12px; }
  .oled.track-changed { animation: track-flash 380ms var(--ease) 1; }
  @keyframes track-flash { 0% { border-left-color: var(--mauve); opacity: 0.55; transform: translateX(6px); } 100% { border-left-color: var(--sky); opacity: 1; transform: translateX(0); } }
  @media (prefers-reduced-motion: reduce) { #card { transition: none; } .oled.track-changed { animation: none; } }

  .title { font-family: var(--font-sans); font-size: 15px; font-weight: 700; letter-spacing: -0.02em; line-height: 1.28; color: var(--text); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; max-width: 484px; }
  .sub { margin-top: 5px; display: flex; align-items: center; gap: 8px; font-family: var(--font-mono); font-size: 11px; color: var(--muted); font-variant-numeric: tabular-nums; }
  .sub .req { color: var(--sky); font-weight: 600; }
  .sub .dur { color: var(--teal); }
  .sub .sep { color: var(--faint); }
  .prog { margin-top: 8px; height: 2px; background: var(--control); overflow: hidden; }
  .prog-fill { height: 100%; width: 0%; background: linear-gradient(90deg, var(--sky), var(--mauve)); transition: width 450ms linear; }
</style>
</head>
<body>
  <div id="card" role="status" aria-live="polite">
    <svg class="cross cross--tl" viewBox="0 0 11 11" aria-hidden="true"><path d="M5.5 0v11M0 5.5h11" stroke="currentColor" stroke-width="1"/></svg>
    <svg class="cross cross--tr" viewBox="0 0 11 11" aria-hidden="true"><path d="M5.5 0v11M0 5.5h11" stroke="currentColor" stroke-width="1"/></svg>
    <svg class="cross cross--bl" viewBox="0 0 11 11" aria-hidden="true"><path d="M5.5 0v11M0 5.5h11" stroke="currentColor" stroke-width="1"/></svg>
    <svg class="cross cross--br" viewBox="0 0 11 11" aria-hidden="true"><path d="M5.5 0v11M0 5.5h11" stroke="currentColor" stroke-width="1"/></svg>

    <div class="matrix">
      <div class="hdr">
        <div class="hdr-left">
          <span class="lamp" aria-hidden="true"></span>
          <span id="hdr-label" class="hdr-label">[ <b>NOW PLAYING</b> ]</span>
        </div>
        <div class="hdr-right">
          <span id="provider" class="chip"></span>
          <span id="q-chip" class="chip chip--queue"></span>
        </div>
      </div>

      <div class="body-cell">
        <div id="oled" class="oled">
          <div id="title" class="title"></div>
          <div id="sub" class="sub"></div>
          <div class="prog"><div id="prog-fill" class="prog-fill"></div></div>
        </div>
      </div>
    </div>
  </div>

<script>
let lastTrackKey = '';
function esc(s) { const d = document.createElement('div'); d.textContent = s || ''; return d.innerHTML; }
function fmtDur(sec) {
  if (typeof sec !== 'number' || !isFinite(sec) || sec < 0) return '';
  const m = Math.floor(sec / 60), s = Math.floor(sec % 60);
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}
async function refresh() {
  try {
    const s = await (await fetch('/api/state')).json();
    const card = document.getElementById('card');
    const oled = document.getElementById('oled');

    if (s.now_playing) {
      const key = `${s.now_playing.title}\u0000${s.now_playing.requester}\u0000${s.now_playing.provider}`;
      const changed = key !== lastTrackKey;
      lastTrackKey = key;

      document.getElementById('hdr-label').innerHTML = s.player_paused
        ? '[ <b>PAUSED</b> ]'
        : '[ <b>NOW PLAYING</b> ]';
      document.getElementById('title').textContent = s.now_playing.title;
      document.getElementById('provider').textContent = (s.now_playing.with_clip ? 'CLIP · ' : '') + (s.now_playing.provider || 'MEDIA').toUpperCase();
      document.getElementById('q-chip').textContent = s.queue.length ? `+${s.queue.length} ОЧЕРЕДЬ` : '';

      const dur = s.now_playing.duration_seconds;
      const timeStr = dur ? `${fmtDur(s.elapsed_seconds)} / ${fmtDur(dur)}` : fmtDur(s.elapsed_seconds);
      document.getElementById('sub').innerHTML =
        `<span>ЗАКАЗ ОТ</span><span class="req">@${esc(s.now_playing.requester)}</span>` +
        (timeStr ? `<span class="sep">//</span><span class="dur">${timeStr}</span>` : '');

      const pct = dur > 0 ? Math.min(100, (s.elapsed_seconds / dur) * 100) : 0;
      document.getElementById('prog-fill').style.width = `${pct}%`;

      card.classList.add('show');

      if (changed) {
        oled.classList.remove('track-changed');
        void oled.offsetWidth;
        oled.classList.add('track-changed');
      }
    } else {
      lastTrackKey = '';
      card.classList.remove('show');
    }
  } catch (e) {}
}
refresh();
setInterval(refresh, 1000);
</script>
</body>
</html>"#;

const CLIP_HTML: &str = r#"<!doctype html>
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

async function poll() {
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
}

poll();
setInterval(poll, 500);
</script>
</body>
</html>"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn web_pages_are_debranded_and_swiss_obsidian() {
        for (name, html) in [("dock", DOCK_HTML), ("overlay", OVERLAY_HTML)] {
            let lower = html.to_lowercase();
            assert!(!lower.contains("vokiry"), "{name} must stay strictly de-branded");
            assert!(!lower.contains("//v"), "{name} must not contain //V personal logo");
            assert!(html.contains("#0b0b13"), "{name} must use recessed OLED well #0b0b13");
            assert!(html.contains("#89dceb"), "{name} must use Glacial Harmony Sky #89dceb");
            assert!(html.contains("#cba6f7"), "{name} must use Glacial Harmony Mauve #cba6f7");
            assert!(html.contains("#94e2d5"), "{name} must use Glacial Harmony Teal #94e2d5");
            assert!(html.contains("/fonts/fonts.css"), "{name} must load self-hosted fonts");
            assert!(html.contains("border-radius: 0"), "{name} must enforce strict 0px corners");
        }
    }

    #[test]
    fn overlay_has_no_infinite_idle_animation() {
        assert!(
            !OVERLAY_HTML.contains("infinite"),
            "OBS overlay must have 0%-CPU idle state with zero infinite animations"
        );
        assert!(
            OVERLAY_HTML.contains("rgba(17, 17, 27, 0.93)"),
            "OBS overlay must use 0.93 opaque Crust backdrop for stream readability"
        );
    }

    #[test]
    fn dock_does_not_use_display_font_at_small_size() {
        assert!(
            !DOCK_HTML.contains("font-family: var(--font-display);"),
            "Unbounded display font must not be used in compact 11px dock"
        );
    }

    #[test]
    fn clip_page_and_hub_lifecycle_behave_cleanly() {
        assert!(CLIP_HTML.contains("background: transparent"));
        assert!(CLIP_HTML.contains("/api/clip/state"));
        assert!(CLIP_HTML.contains("/api/clip/stream"));
        assert!(!CLIP_HTML.contains("infinite"));

        let mut hub = ClipHub::new(false, 80);
        assert!(!hub.is_client_connected());
        hub.last_heartbeat = Some(Instant::now());
        assert!(hub.is_client_connected());

        let (tx, _rx) = mpsc::unbounded_channel();
        let seq = hub.start_clip(
            "https://example.com/v.mp4".into(),
            HashMap::new(),
            "video/mp4".into(),
            None,
            75,
            tx,
        );
        assert_eq!(seq, 1);
        assert_eq!(hub.desired_volume, 75);
        assert!(hub.active.is_some());
        hub.clear_clip(seq);
        assert!(hub.active.is_none());
    }
}
