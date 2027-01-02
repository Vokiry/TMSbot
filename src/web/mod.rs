//! Lightweight local HTTP server (`localhost:17455` on both `127.0.0.1` and `[::1]`) serving:
//! - OAuth 2.0 PKCE callback (`/auth/callback`)
//! - OBS Custom Dock (`/dock`) with live progress, pause/skip/ban, manual add, and per-track remove
//! - Transparent Broadcast Now Playing Overlay (`/overlay`) with live progress bar
//! - Optional OBS Browser Source Video Clip Player (`/clip` + `/api/clip/stream`)
//! - Self-hosted offline Cyrillic+Latin fonts (`/fonts/*`) in Swiss Obsidian × Glacial Harmony design system

mod pages;

use crate::web::pages::{CLIP_HTML, DOCK_HTML, FONTS_CSS, OVERLAY_HTML};
use axum::body::Body;
use axum::extract::{Path, Query, Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream::{self, Stream};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{info, warn};
use url::Url;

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
    pub player_volume: u8,
    pub queue_closed: bool,
    pub elapsed_seconds: u64,
    pub now_playing: Option<TrackSummary>,
    pub queue: Vec<TrackSummary>,
}

/// Thread-safe snapshot store paired with a monotonic `watch` channel for real-time SSE push.
pub struct SharedLiveState {
    inner: Mutex<LiveSnapshot>,
    version_tx: watch::Sender<u64>,
}

impl Default for SharedLiveState {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedLiveState {
    pub fn new() -> Self {
        let (version_tx, _) = watch::channel(0u64);
        Self {
            inner: Mutex::new(LiveSnapshot::default()),
            version_tx,
        }
    }

    pub fn read(&self) -> LiveSnapshot {
        self.inner.lock().unwrap().clone()
    }

    /// Mutate the snapshot under the mutex, release the lock, then wake all SSE subscribers.
    pub fn update(&self, f: impl FnOnce(&mut LiveSnapshot)) {
        {
            let mut guard = self.inner.lock().unwrap();
            f(&mut guard);
        }
        self.version_tx.send_modify(|v| *v = v.wrapping_add(1));
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.version_tx.subscribe()
    }
}

#[derive(Debug, Clone)]
pub enum ControlCommand {
    Skip,
    TogglePause,
    SetVolume(u8),
    RemoveAt(usize),
    MoveQueueItem {
        from: usize,
        to: usize,
    },
    PromoteQueueItem(usize),
    ToggleQueueClosed,
    ReplayTrack {
        url: String,
        with_clip: bool,
    },
    ClearHistory,
    ClearQueue,
    AddManual(String),
    BanCurrent,
    BanUrl(String),
    UnbanUrl(String),
    ClearBans,
    ResetUserLimits,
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
    UpdateBotConfig(Box<crate::config::TwitchConfig>),
    UpdateNetworkConfig(Box<crate::config::NetworkConfig>),
    SetClipEnabled(bool),
}

#[derive(Debug, Clone)]
pub enum ClipStreamSource {
    LocalFile {
        path: PathBuf,
        content_type: String,
    },
    RemoteProxy {
        stream_url: String,
        headers: HashMap<String, String>,
        content_type: String,
        proxy_url: Option<String>,
        force_ipv4: bool,
    },
}

#[derive(Debug, Clone)]
pub struct ActiveClipStream {
    pub seq: u64,
    pub source: ClipStreamSource,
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
        source: ClipStreamSource,
        volume: u8,
        event_tx: mpsc::UnboundedSender<ClipEvent>,
    ) -> u64 {
        self.seq_counter += 1;
        let seq = self.seq_counter;
        self.desired_paused = false;
        self.desired_volume = volume.clamp(5, 100);
        self.active = Some(ActiveClipStream { seq, source });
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
    pub live: Arc<SharedLiveState>,
    pub clip_hub: Arc<Mutex<ClipHub>>,
    pub cmd_tx: mpsc::UnboundedSender<ControlCommand>,
    pub focus_tx: mpsc::UnboundedSender<()>,
    pub oauth_slot: PendingOAuthSlot,
    pub direct_http: reqwest::Client,
    pub direct_http_v4: reqwest::Client,
    pub proxy_http_cache: Arc<Mutex<HashMap<(String, bool), reqwest::Client>>>,
}

impl WebState {
    pub fn build_direct_http() -> reqwest::Client {
        reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(12))
            .build()
            .unwrap_or_default()
    }

    pub fn build_direct_http_v4() -> reqwest::Client {
        reqwest::Client::builder()
            .no_proxy()
            .local_address(IpAddr::V4(Ipv4Addr::UNSPECIFIED))
            .connect_timeout(Duration::from_secs(12))
            .build()
            .unwrap_or_default()
    }

    pub fn http_client_for_proxy(
        &self,
        proxy_url: Option<&str>,
        force_ipv4: bool,
    ) -> Option<reqwest::Client> {
        let fallback = || {
            if force_ipv4 {
                self.direct_http_v4.clone()
            } else {
                self.direct_http.clone()
            }
        };
        let Some(proxy) = proxy_url.map(str::trim).filter(|p| !p.is_empty()) else {
            return Some(fallback());
        };
        let key = (proxy.to_string(), force_ipv4);
        if let Some(existing) = self.proxy_http_cache.lock().unwrap().get(&key) {
            return Some(existing.clone());
        }
        let p = match reqwest::Proxy::all(proxy) {
            Ok(p) => p,
            Err(err) => {
                warn!("Невалидный прокси для /api/clip/stream ({proxy}): {err}");
                return Some(fallback());
            }
        };
        let mut builder = reqwest::Client::builder()
            .proxy(p)
            .connect_timeout(Duration::from_secs(12));
        if force_ipv4 {
            builder = builder.local_address(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        }
        let built = builder.build().ok()?;
        let mut cache = self.proxy_http_cache.lock().unwrap();
        if cache.len() >= 8 {
            cache.clear();
        }
        cache.insert(key, built.clone());
        Some(built)
    }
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
struct VolumeBody {
    volume: u8,
}

#[derive(Deserialize)]
struct MoveQueueBody {
    from: usize,
    to: usize,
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

pub fn html_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

fn is_local_host_name(host: &str) -> bool {
    let h = host.trim().to_ascii_lowercase();
    matches!(h.as_str(), "localhost" | "127.0.0.1" | "[::1]" | "::1")
}

fn is_valid_local_host_header(raw_host: &str) -> bool {
    let trimmed = raw_host.trim();
    if trimmed.is_empty() || trimmed.contains('@') || trimmed.contains('/') || trimmed.contains('\\') {
        return false;
    }
    Url::parse(&format!("http://{trimmed}"))
        .ok()
        .and_then(|u| u.host_str().map(is_local_host_name))
        .unwrap_or(false)
}

async fn local_security_guard(req: Request, next: Next) -> Response {
    let headers = req.headers();

    // 1. Block DNS rebinding on ALL routes (GET and POST)
    if let Some(host_val) = headers.get(header::HOST) {
        let Ok(host_str) = host_val.to_str() else {
            return StatusCode::FORBIDDEN.into_response();
        };
        if !is_valid_local_host_header(host_str) {
            return StatusCode::FORBIDDEN.into_response();
        }
    }

    // 2. Block cross-site CSRF on state-mutating endpoints
    let method = req.method();
    if matches!(
        *method,
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    ) {
        if let Some(sfs) = headers.get("sec-fetch-site") {
            let Ok(sfs_str) = sfs.to_str() else {
                return StatusCode::FORBIDDEN.into_response();
            };
            let sfs_lower = sfs_str.trim().to_ascii_lowercase();
            if sfs_lower != "same-origin" && sfs_lower != "none" {
                return StatusCode::FORBIDDEN.into_response();
            }
        }

        if let Some(origin) = headers.get(header::ORIGIN) {
            let Ok(origin_str) = origin.to_str() else {
                return StatusCode::FORBIDDEN.into_response();
            };
            let ok = Url::parse(origin_str.trim())
                .ok()
                .is_some_and(|u| {
                    u.scheme() == "http" && u.host_str().is_some_and(is_local_host_name)
                });
            if !ok {
                return StatusCode::FORBIDDEN.into_response();
            }
        } else if let Some(referer) = headers.get(header::REFERER) {
            let Ok(referer_str) = referer.to_str() else {
                return StatusCode::FORBIDDEN.into_response();
            };
            let ok = Url::parse(referer_str.trim())
                .ok()
                .is_some_and(|u| u.host_str().is_some_and(is_local_host_name));
            if !ok {
                return StatusCode::FORBIDDEN.into_response();
            }
        }
    }

    next.run(req).await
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
        .route("/api/events", get(api_events))
        .route("/api/clip/state", get(api_clip_state))
        .route("/api/clip/stream", get(api_clip_stream).head(api_clip_stream))
        .route("/api/clip/progress", post(api_clip_progress))
        .route("/api/clip/ended", post(api_clip_ended))
        .route("/api/clip/error", post(api_clip_error))
        .route("/api/skip", post(api_skip))
        .route("/api/pause", post(api_pause))
        .route("/api/volume", post(api_volume))
        .route("/api/ban", post(api_ban))
        .route("/api/clear", post(api_clear))
        .route("/api/remove/{idx}", post(api_remove))
        .route("/api/queue/move", post(api_queue_move))
        .route("/api/queue/promote/{idx}", post(api_queue_promote))
        .route("/api/queue/toggle-accepting", post(api_queue_toggle_accepting))
        .route("/api/add", post(api_add))
        .layer(middleware::from_fn(local_security_guard))
        .with_state(state)
}

/// Bind on `127.0.0.1:port` and (best-effort) `[::1]:port` so `http://localhost:port` works
/// reliably regardless of whether the OS resolves `localhost` to IPv4 or IPv6 first.
pub async fn start_web_server(
    port: u16,
    state: WebState,
    bind_status_tx: oneshot::Sender<Result<(), String>>,
) {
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
            let _ = bind_status_tx.send(Ok(()));
            info!(
                "Локальный сервер запущен: http://localhost:{port}/dock, /overlay, /auth/callback"
            );
            if let Err(err) = axum::serve(listener, app_v4).await {
                warn!("Ошибка HTTP сервера OBS Dock/Overlay: {err}");
            }
        }
        Err(err) => {
            let msg = format!(
                "Порт {port} занят другой программой ({err}) — вход Twitch и OBS-источники недоступны"
            );
            warn!("Не удалось запустить HTTP сервер на {addr_v4}: {err}");
            let _ = bind_status_tx.send(Err(msg));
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

    let (status_label, dot_color, title, desc) = if ok && delivered {
        (
            "Вход выполнен",
            "#a6e3a1",
            "Авторизация Twitch завершена",
            "Токен получен и сохранён. Эту вкладку можно закрыть и вернуться в TMSbot.",
        )
    } else if ok {
        (
            "Требуется внимание",
            "#f9e2af",
            "Ответ не доставлен в активное окно",
            "Окно входа TMSbot не ожидало этот ответ (возможно, была открыта копия в трее или сессия устарела). Закройте лишние копии и нажмите «Войти через Twitch» ещё раз.",
        )
    } else {
        (
            "Ошибка входа",
            "#f38ba8",
            "Авторизация отклонена",
            err_msg.as_deref().unwrap_or("Код авторизации не получен."),
        )
    };

    let status_label_esc = html_escape(status_label);
    let title_esc = html_escape(title);
    let desc_esc = html_escape(desc);

    Html(format!(
        r#"<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<title>TMSbot · Авторизация Twitch</title>
<link rel="stylesheet" href="/fonts/fonts.css">
<style>
  *, *::before, *::after {{ box-sizing:border-box; margin:0; padding:0; }}
  body {{ background:#11111b; color:#cdd6f4; font-family:'Geologica',-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif; min-height:100vh; display:grid; place-items:center; padding:24px; -webkit-font-smoothing:antialiased; }}
  .card {{ position:relative; max-width:440px; width:100%; background:#181825; border:1px solid rgba(205,214,244,0.16); box-shadow:inset 0 1px 0 rgba(205,214,244,0.06); border-radius:0; padding:24px; }}
  .card::before {{ content:""; position:absolute; top:0; left:0; right:0; height:1.5px; background:linear-gradient(90deg, #89dceb 0%, rgba(137,220,235,0.56) 45%, rgba(203,166,247,0.62) 80%, transparent 100%); pointer-events:none; }}
  .top {{ display:flex; align-items:center; justify-content:space-between; gap:12px; margin-bottom:16px; }}
  .brand {{ font-family:'Unbounded','Geologica',sans-serif; font-size:14px; font-weight:600; letter-spacing:-0.02em; color:#cdd6f4; }}
  .status {{ display:inline-flex; align-items:center; gap:8px; font-size:12px; font-weight:500; color:{dot_color}; }}
  .lamp {{ width:6px; height:6px; border-radius:0; background:{dot_color}; flex-shrink:0; }}
  h1 {{ font-size:18px; font-weight:600; line-height:1.3; margin-bottom:8px; color:#cdd6f4; }}
  p {{ color:#a6adc8; font-size:14px; line-height:1.5; }}
</style>
</head>
<body>
  <main class="card">
    <div class="top">
      <span class="brand">TMSbot</span>
      <div class="status"><span class="lamp" aria-hidden="true"></span>{status_label_esc}</div>
    </div>
    <h1>{title_esc}</h1>
    <p>{desc_esc}</p>
  </main>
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
    Json(st.live.read())
}

async fn api_events(
    State(st): State<WebState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = st.live.subscribe();
    let live = Arc::clone(&st.live);
    let event_stream = stream::unfold((live, rx, true), |(live, mut rx, initial)| async move {
        if !initial && rx.changed().await.is_err() {
            return None;
        }
        let payload = serde_json::to_string(&live.read()).unwrap_or_else(|_| "{}".to_string());
        Some((Ok(Event::default().data(payload)), (live, rx, false)))
    });

    Sse::new(event_stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("ping"))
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

async fn api_volume(
    State(st): State<WebState>,
    Json(body): Json<VolumeBody>,
) -> Json<serde_json::Value> {
    let vol = body.volume.clamp(5, 100);
    let _ = st.cmd_tx.send(ControlCommand::SetVolume(vol));
    Json(serde_json::json!({ "ok": true, "volume": vol }))
}

async fn api_queue_move(
    State(st): State<WebState>,
    Json(body): Json<MoveQueueBody>,
) -> Json<serde_json::Value> {
    let _ = st.cmd_tx.send(ControlCommand::MoveQueueItem {
        from: body.from,
        to: body.to,
    });
    Json(serde_json::json!({ "ok": true }))
}

async fn api_queue_promote(
    State(st): State<WebState>,
    Path(idx): Path<usize>,
) -> Json<serde_json::Value> {
    let _ = st.cmd_tx.send(ControlCommand::PromoteQueueItem(idx));
    Json(serde_json::json!({ "ok": true }))
}

async fn api_queue_toggle_accepting(State(st): State<WebState>) -> Json<serde_json::Value> {
    let _ = st.cmd_tx.send(ControlCommand::ToggleQueueClosed);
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

/// Parse a single HTTP `Range: bytes=...` header into an inclusive `(start, end)` byte window.
fn parse_byte_range(raw: &str, total: u64) -> Option<(u64, u64)> {
    if total == 0 {
        return None;
    }
    let spec = raw.trim().strip_prefix("bytes=")?.trim();
    if spec.contains(',') {
        return None;
    }
    let (start_s, end_s) = spec.split_once('-')?;
    let start_s = start_s.trim();
    let end_s = end_s.trim();

    if start_s.is_empty() {
        let suffix: u64 = end_s.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total.saturating_sub(suffix);
        Some((start, total - 1))
    } else {
        let start: u64 = start_s.parse().ok()?;
        if start >= total {
            return None;
        }
        let end = if end_s.is_empty() {
            total - 1
        } else {
            let parsed_end: u64 = end_s.parse().ok()?;
            if parsed_end < start {
                return None;
            }
            parsed_end.min(total - 1)
        };
        Some((start, end))
    }
}

/// Range- and HEAD-capable media handler feeding `<video>` in OBS CEF either from a local
/// temporary MP4/WebM file (primary hybrid mode) or through our IPv4-consistent RU proxy.
async fn api_clip_stream(
    State(st): State<WebState>,
    method: Method,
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

    match active.source {
        ClipStreamSource::LocalFile { path, content_type } => {
            let Ok(meta) = tokio::fs::metadata(&path).await else {
                warn!("Локальный файл клипа не найден: {}", path.display());
                return StatusCode::NOT_FOUND.into_response();
            };
            let total = meta.len();
            if total == 0 {
                return StatusCode::NOT_FOUND.into_response();
            }

            let range_hdr = req_headers.get(header::RANGE).and_then(|v| v.to_str().ok());
            let (status, start, end) = if let Some(raw_range) = range_hdr {
                match parse_byte_range(raw_range, total) {
                    Some((s, e)) => (StatusCode::PARTIAL_CONTENT, s, e),
                    None => {
                        let mut h = HeaderMap::new();
                        if let Ok(val) = HeaderValue::from_str(&format!("bytes */{total}")) {
                            h.insert(header::CONTENT_RANGE, val);
                        }
                        return (StatusCode::RANGE_NOT_SATISFIABLE, h).into_response();
                    }
                }
            } else {
                (StatusCode::OK, 0, total - 1)
            };

            let len = end - start + 1;
            let mut out_headers = HeaderMap::new();
            if let Ok(val) = HeaderValue::from_str(&content_type) {
                out_headers.insert(header::CONTENT_TYPE, val);
            }
            if let Ok(val) = HeaderValue::from_str(&len.to_string()) {
                out_headers.insert(header::CONTENT_LENGTH, val);
            }
            out_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            out_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            if status == StatusCode::PARTIAL_CONTENT
                && let Ok(val) = HeaderValue::from_str(&format!("bytes {start}-{end}/{total}"))
            {
                out_headers.insert(header::CONTENT_RANGE, val);
            }

            if method == Method::HEAD {
                return (status, out_headers, Body::empty()).into_response();
            }

            let mut file = match tokio::fs::File::open(&path).await {
                Ok(f) => f,
                Err(err) => {
                    warn!("Не удалось открыть локальный файл клипа ({}): {err}", path.display());
                    return StatusCode::NOT_FOUND.into_response();
                }
            };
            if start > 0 && file.seek(std::io::SeekFrom::Start(start)).await.is_err() {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            }

            let file_stream = stream::unfold((file, len), |(mut f, remaining)| async move {
                if remaining == 0 {
                    return None;
                }
                let to_read = remaining.min(64 * 1024) as usize;
                let mut buf = vec![0u8; to_read];
                match f.read(&mut buf).await {
                    Ok(0) | Err(_) => None,
                    Ok(n) => {
                        buf.truncate(n);
                        Some((Ok::<_, std::io::Error>(axum::body::Bytes::from(buf)), (f, remaining - n as u64)))
                    }
                }
            });

            (status, out_headers, Body::from_stream(file_stream)).into_response()
        }
        ClipStreamSource::RemoteProxy {
            stream_url,
            headers,
            content_type,
            proxy_url,
            force_ipv4,
        } => {
            let Some(client) = st.http_client_for_proxy(proxy_url.as_deref(), force_ipv4) else {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            };

            let mut upstream = if method == Method::HEAD {
                client.head(&stream_url)
            } else {
                client.get(&stream_url)
            };
            for (k, v) in &headers {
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
                    warn!("Ошибка upstream /api/clip/stream: {err}");
                    return StatusCode::BAD_GATEWAY.into_response();
                }
            };

            let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::OK);
            if !status.is_success() && status != StatusCode::PARTIAL_CONTENT {
                warn!("Upstream /api/clip/stream вернул статус {status}");
            }
            let mut out_headers = HeaderMap::new();

            if let Some(ct) = resp.headers().get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok())
                && let Ok(val) = HeaderValue::from_str(ct)
            {
                out_headers.insert(header::CONTENT_TYPE, val);
            } else if let Ok(val) = HeaderValue::from_str(&content_type) {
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

            let body = if method == Method::HEAD {
                Body::empty()
            } else {
                Body::from_stream(resp.bytes_stream())
            };
            (status, out_headers, body).into_response()
        }
    }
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
        "unbounded-600-cyrillic.woff2" => {
            Some(include_bytes!("../../assets/fonts/unbounded-600-cyrillic.woff2"))
        }
        "unbounded-600-latin.woff2" => {
            Some(include_bytes!("../../assets/fonts/unbounded-600-latin.woff2"))
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn web_pages_follow_swiss_obsidian_glacial_harmony_tokens() {
        for (name, html) in [("dock", DOCK_HTML), ("overlay", OVERLAY_HTML)] {
            let lower = html.to_lowercase();
            assert!(!lower.contains("vokiry"), "{name} must stay strictly de-branded");
            assert!(!lower.contains("//v"), "{name} must not contain personal logo");
            assert!(!lower.contains("radial-gradient"), "{name} must have zero color wash blobs");
            assert!(!lower.contains("cross--"), "{name} must have zero decorative crosshairs");
            assert!(!lower.contains("border-radius: 12px"), "{name} must use strict 0px Swiss Obsidian geometry");
            assert!(html.contains("#89dceb"), "{name} must use Glacial Harmony Sky accent");
            assert!(html.contains("#cba6f7"), "{name} must use Glacial Harmony Mauve accent");
            assert!(html.contains("/fonts/fonts.css"), "{name} must load self-hosted fonts");
        }
        assert!(DOCK_HTML.contains("'Unbounded'"), "dock must use Unbounded for header wordmark");
        assert!(DOCK_HTML.contains("#11111b"), "dock must use Mocha Crust canvas");
        assert!(DOCK_HTML.contains("#181825"), "dock must use Mocha Mantle panels");
        assert!(DOCK_HTML.contains("#0b0b13"), "dock must use recessed OLED well");
        assert!(OVERLAY_HTML.contains("rgba(17, 17, 27, 0.93)"), "overlay must use 0.93 Crust backdrop");
        assert!(OVERLAY_HTML.contains("spectrum"), "overlay must include calm-reactive spectrum bars");
    }

    #[test]
    fn web_pages_have_zero_idle_animations_and_respect_reduced_motion() {
        for (name, html) in [("dock", DOCK_HTML), ("clip", CLIP_HTML)] {
            assert!(
                !html.contains("infinite"),
                "{name} must have zero infinite looping animations"
            );
        }
        assert!(
            OVERLAY_HTML.contains("prefers-reduced-motion: reduce"),
            "overlay must honor prefers-reduced-motion"
        );
        assert!(
            OVERLAY_HTML.contains(".spectrum.is-playing span"),
            "overlay spectrum animation must only run while actively playing"
        );
    }

    #[test]
    fn fonts_css_exposes_canonical_font_families() {
        assert!(FONTS_CSS.contains("'Unbounded'"));
        assert!(FONTS_CSS.contains("'Geologica'"));
        assert!(FONTS_CSS.contains("'JetBrains Mono'"));
    }

    #[test]
    fn html_escape_neutralizes_xss_chars() {
        assert_eq!(
            html_escape(r#"<script>alert("x" & 'y')</script>"#),
            "&lt;script&gt;alert(&quot;x&quot; &amp; &#39;y&#39;)&lt;/script&gt;"
        );
    }

    #[tokio::test]
    async fn local_http_security_blocks_xss_csrf_and_dns_rebinding() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let (focus_tx, _focus_rx) = mpsc::unbounded_channel();
        let state = WebState {
            live: Arc::new(SharedLiveState::new()),
            clip_hub: Arc::new(Mutex::new(ClipHub::new(false, 80))),
            cmd_tx,
            focus_tx,
            oauth_slot: Arc::new(Mutex::new(None)),
            direct_http: WebState::build_direct_http(),
            direct_http_v4: WebState::build_direct_http_v4(),
            proxy_http_cache: Arc::new(Mutex::new(HashMap::new())),
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, build_router(state)).await;
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let base = format!("http://{addr}");

        // 1. Reflected XSS escaped in /auth/callback
        let xss_body = client
            .get(format!(
                "{base}/auth/callback?error_description=%3Cscript%3Ealert(1)%3C/script%3E"
            ))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(!xss_body.contains("<script>"));
        assert!(xss_body.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));

        // 2. Cross-site Origin rejected with 403
        let st_origin = client
            .post(format!("{base}/api/clear"))
            .header(header::ORIGIN, "https://evil.example")
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(st_origin, StatusCode::FORBIDDEN);

        // 3. Sec-Fetch-Site: cross-site rejected with 403
        let st_sfs = client
            .post(format!("{base}/api/clear"))
            .header("Sec-Fetch-Site", "cross-site")
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(st_sfs, StatusCode::FORBIDDEN);

        // 4. DNS rebinding Host rejected with 403
        let st_host = client
            .get(format!("{base}/api/state"))
            .header(header::HOST, "evil.example")
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(st_host, StatusCode::FORBIDDEN);

        // 5. Same-origin localhost POST succeeds
        let st_ok = client
            .post(format!("{base}/api/clear"))
            .header(header::ORIGIN, format!("http://localhost:{}", addr.port()))
            .header("Sec-Fetch-Site", "same-origin")
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(st_ok, StatusCode::OK);

        // 6. Native client POST /api/focus without Origin/Sec-Fetch-Site succeeds
        let st_focus = client
            .post(format!("{base}/api/focus"))
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(st_focus, StatusCode::OK);

        server.abort();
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
            ClipStreamSource::RemoteProxy {
                stream_url: "https://example.com/v.mp4".into(),
                headers: HashMap::new(),
                content_type: "video/mp4".into(),
                proxy_url: None,
                force_ipv4: true,
            },
            75,
            tx,
        );
        assert_eq!(seq, 1);
        assert_eq!(hub.desired_volume, 75);
        assert!(hub.active.is_some());
        hub.clear_clip(seq);
        assert!(hub.active.is_none());
    }

    #[test]
    fn parse_byte_range_handles_standard_and_invalid_ranges() {
        assert_eq!(parse_byte_range("bytes=0-", 100), Some((0, 99)));
        assert_eq!(parse_byte_range("bytes=0-9", 100), Some((0, 9)));
        assert_eq!(parse_byte_range("bytes=50-500", 100), Some((50, 99)));
        assert_eq!(parse_byte_range("bytes=-10", 100), Some((90, 99)));
        assert_eq!(parse_byte_range("bytes=-200", 100), Some((0, 99)));
        assert_eq!(parse_byte_range("bytes=100-", 100), None);
        assert_eq!(parse_byte_range("bytes=10-5", 100), None);
        assert_eq!(parse_byte_range("bytes=-0", 100), None);
        assert_eq!(parse_byte_range("items=0-5", 100), None);
        assert_eq!(parse_byte_range("bytes=0-1, 2-3", 100), None);
        assert_eq!(parse_byte_range("bytes=0-", 0), None);
    }

    #[tokio::test]
    async fn local_clip_stream_supports_head_full_get_and_byte_ranges() {
        let tmp_path = std::env::temp_dir().join("tmsbot_local_clip_test.mp4");
        let payload = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
        std::fs::write(&tmp_path, payload).unwrap();

        let hub = Arc::new(Mutex::new(ClipHub::new(true, 80)));
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let seq = hub.lock().unwrap().start_clip(
            ClipStreamSource::LocalFile {
                path: tmp_path.clone(),
                content_type: "video/mp4".into(),
            },
            80,
            ev_tx,
        );

        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let (focus_tx, _focus_rx) = mpsc::unbounded_channel();
        let state = WebState {
            live: Arc::new(SharedLiveState::new()),
            clip_hub: Arc::clone(&hub),
            cmd_tx,
            focus_tx,
            oauth_slot: Arc::new(Mutex::new(None)),
            direct_http: WebState::build_direct_http(),
            direct_http_v4: WebState::build_direct_http_v4(),
            proxy_http_cache: Arc::new(Mutex::new(HashMap::new())),
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, build_router(state)).await;
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("http://{addr}/api/clip/stream?v={seq}");

        // HEAD returns 200 with Content-Length and empty body
        let head_resp = client.head(&url).send().await.unwrap();
        assert_eq!(head_resp.status(), StatusCode::OK);
        assert_eq!(
            head_resp
                .headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok()),
            Some("36")
        );
        assert_eq!(head_resp.bytes().await.unwrap().len(), 0);

        // Full GET returns entire payload
        let full_resp = client.get(&url).send().await.unwrap();
        assert_eq!(full_resp.status(), StatusCode::OK);
        assert_eq!(full_resp.bytes().await.unwrap().as_ref(), payload);

        // Range GET returns 206 Partial Content with exact slice
        let range_resp = client
            .get(&url)
            .header(header::RANGE, "bytes=10-15")
            .send()
            .await
            .unwrap();
        assert_eq!(range_resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            range_resp
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok()),
            Some("bytes 10-15/36")
        );
        assert_eq!(range_resp.bytes().await.unwrap().as_ref(), b"ABCDEF");

        // Out-of-range returns 416
        let bad_resp = client
            .get(&url)
            .header(header::RANGE, "bytes=999-")
            .send()
            .await
            .unwrap();
        assert_eq!(bad_resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);

        server.abort();
        let _ = std::fs::remove_file(&tmp_path);
    }

    #[tokio::test]
    async fn sse_events_endpoint_streams_initial_and_live_updates() {
        let live = Arc::new(SharedLiveState::new());
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let (focus_tx, _focus_rx) = mpsc::unbounded_channel();
        let state = WebState {
            live: Arc::clone(&live),
            clip_hub: Arc::new(Mutex::new(ClipHub::new(false, 80))),
            cmd_tx,
            focus_tx,
            oauth_slot: Arc::new(Mutex::new(None)),
            direct_http: WebState::build_direct_http(),
            direct_http_v4: WebState::build_direct_http_v4(),
            proxy_http_cache: Arc::new(Mutex::new(HashMap::new())),
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, build_router(state)).await;
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let mut resp = client
            .get(format!("http://{addr}/api/events"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let ct = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(ct.starts_with("text/event-stream"), "unexpected content-type: {ct}");

        // First chunk is the initial snapshot
        let first = tokio::time::timeout(Duration::from_secs(3), resp.chunk())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let first_str = String::from_utf8_lossy(&first);
        assert!(first_str.contains(r#""bot_running":false"#), "first={first_str}");

        // Mutate state and verify push arrives promptly
        live.update(|snap| snap.bot_running = true);
        let second = tokio::time::timeout(Duration::from_secs(3), resp.chunk())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let second_str = String::from_utf8_lossy(&second);
        assert!(second_str.contains(r#""bot_running":true"#), "second={second_str}");

        drop(resp);
        server.abort();
    }

    #[tokio::test]
    async fn dock_control_endpoints_dispatch_volume_reorder_and_close_queue() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let (focus_tx, _focus_rx) = mpsc::unbounded_channel();
        let state = WebState {
            live: Arc::new(SharedLiveState::new()),
            clip_hub: Arc::new(Mutex::new(ClipHub::new(false, 80))),
            cmd_tx,
            focus_tx,
            oauth_slot: Arc::new(Mutex::new(None)),
            direct_http: WebState::build_direct_http(),
            direct_http_v4: WebState::build_direct_http_v4(),
            proxy_http_cache: Arc::new(Mutex::new(HashMap::new())),
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, build_router(state)).await;
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let base = format!("http://{addr}");

        // Cross-site Origin must still be blocked on all new endpoints
        for (path, body) in [
            ("/api/volume", Some(serde_json::json!({ "volume": 50 }))),
            ("/api/queue/move", Some(serde_json::json!({ "from": 2, "to": 0 }))),
            ("/api/queue/promote/1", None),
            ("/api/queue/toggle-accepting", None),
        ] {
            let mut req = client
                .post(format!("{base}{path}"))
                .header(header::ORIGIN, "https://evil.example");
            if let Some(json_body) = body {
                req = req.json(&json_body);
            }
            assert_eq!(req.send().await.unwrap().status(), StatusCode::FORBIDDEN);
        }

        // Valid local requests dispatch expected ControlCommands
        assert_eq!(
            client
                .post(format!("{base}/api/volume"))
                .json(&serde_json::json!({ "volume": 150 }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert!(matches!(cmd_rx.recv().await, Some(ControlCommand::SetVolume(100))));

        assert_eq!(
            client
                .post(format!("{base}/api/queue/move"))
                .json(&serde_json::json!({ "from": 2, "to": 1 }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert!(matches!(
            cmd_rx.recv().await,
            Some(ControlCommand::MoveQueueItem { from: 2, to: 1 })
        ));

        assert_eq!(
            client
                .post(format!("{base}/api/queue/promote/3"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert!(matches!(
            cmd_rx.recv().await,
            Some(ControlCommand::PromoteQueueItem(3))
        ));

        assert_eq!(
            client
                .post(format!("{base}/api/queue/toggle-accepting"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert!(matches!(cmd_rx.recv().await, Some(ControlCommand::ToggleQueueClosed)));

        server.abort();
    }
}
