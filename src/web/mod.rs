//! Lightweight local HTTP server (`localhost:17455` on both `127.0.0.1` and `[::1]`) serving:
//! - OAuth 2.0 PKCE callback (`/auth/callback`)
//! - OBS Custom Dock (`/dock`) with live progress, pause/skip/ban, manual add, and per-track remove
//! - Transparent Broadcast Now Playing Overlay (`/overlay`) with live progress bar
//! - Optional OBS Browser Source Video Clip Player (`/clip` + `/api/clip/stream`)
//! - Self-hosted offline Cyrillic+Latin fonts (`/fonts/*`) in Studio Graphite design system

use axum::body::Body;
use axum::extract::{Path, Query, Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};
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
    UpdateBotConfig(Box<crate::config::TwitchConfig>),
    UpdateNetworkConfig(Box<crate::config::NetworkConfig>),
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
    pub direct_http: reqwest::Client,
    pub proxy_http_cache: Arc<Mutex<HashMap<String, reqwest::Client>>>,
}

impl WebState {
    pub fn build_direct_http() -> reqwest::Client {
        reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(12))
            .build()
            .unwrap_or_default()
    }

    pub fn http_client_for_proxy(&self, proxy_url: Option<&str>) -> Option<reqwest::Client> {
        let Some(proxy) = proxy_url.map(str::trim).filter(|p| !p.is_empty()) else {
            return Some(self.direct_http.clone());
        };
        if let Some(existing) = self.proxy_http_cache.lock().unwrap().get(proxy) {
            return Some(existing.clone());
        }
        let p = match reqwest::Proxy::all(proxy) {
            Ok(p) => p,
            Err(err) => {
                warn!("Невалидный прокси для /api/clip/stream ({proxy}): {err}");
                return Some(self.direct_http.clone());
            }
        };
        let built = reqwest::Client::builder()
            .proxy(p)
            .connect_timeout(Duration::from_secs(12))
            .build()
            .ok()?;
        let mut cache = self.proxy_http_cache.lock().unwrap();
        if cache.len() >= 8 {
            cache.clear();
        }
        cache.insert(proxy.to_string(), built.clone());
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
            "#4cc38a",
            "Авторизация Twitch завершена",
            "Токен получен и сохранён. Эту вкладку можно закрыть и вернуться в TMSbot.",
        )
    } else if ok {
        (
            "Требуется внимание",
            "#e5b567",
            "Ответ не доставлен в активное окно",
            "Окно входа TMSbot не ожидало этот ответ (возможно, была открыта копия в трее или сессия устарела). Закройте лишние копии и нажмите «Войти через Twitch» ещё раз.",
        )
    } else {
        (
            "Ошибка входа",
            "#e5484d",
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
<title>TMSbot — Авторизация Twitch</title>
<link rel="stylesheet" href="/fonts/fonts.css">
<style>
  *, *::before, *::after {{ box-sizing:border-box; margin:0; padding:0; }}
  body {{ background:#141415; color:#ededed; font-family:'Geologica',-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif; min-height:100vh; display:grid; place-items:center; padding:24px; -webkit-font-smoothing:antialiased; }}
  .card {{ max-width:440px; width:100%; background:#19191b; border:1px solid rgba(237,237,237,0.08); border-radius:12px; padding:24px; }}
  .status {{ display:inline-flex; align-items:center; gap:8px; font-size:12px; font-weight:500; color:{dot_color}; margin-bottom:16px; }}
  .dot {{ width:6px; height:6px; border-radius:50%; background:{dot_color}; flex-shrink:0; }}
  h1 {{ font-size:18px; font-weight:500; line-height:1.3; margin-bottom:8px; color:#ededed; }}
  p {{ color:#a1a1a6; font-size:14px; line-height:1.5; }}
</style>
</head>
<body>
  <main class="card">
    <div class="status"><span class="dot" aria-hidden="true"></span>{status_label_esc}</div>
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

    let Some(client) = st.http_client_for_proxy(active.proxy_url.as_deref()) else {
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

const FONTS_CSS: &str = r#"/* Self-hosted offline Cyrillic + Latin typography (2-family pairing) */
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

const DOCK_HTML: &str = r#"<!doctype html>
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
  .btn--compact { height: 28px; padding: 0 10px; border-radius: 6px; font-size: 12px; }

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
    display: grid; grid-template-columns: 28px minmax(0, 1fr) auto 28px;
    align-items: center; gap: 8px; min-height: 36px; padding: 4px 8px 4px 12px;
    border-bottom: 1px solid var(--hairline);
  }
  .queue-item:last-child { border-bottom: none; }
  .queue-idx { font-family: var(--font-mono); font-size: 12px; color: var(--muted); font-variant-numeric: tabular-nums; }
  .queue-item:first-child .queue-idx { color: var(--accent); }
  .queue-track { min-width: 0; font-size: 13px; color: var(--text); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .queue-meta { font-family: var(--font-mono); font-size: 12px; color: var(--muted); white-space: nowrap; }
  .queue-rm {
    width: 24px; height: 24px; border-radius: 6px; border: 1px solid transparent;
    background: transparent; color: var(--muted); font-size: 14px; cursor: pointer;
    transition: color 150ms var(--ease), background-color 150ms var(--ease);
  }
  .queue-rm:hover { color: var(--danger); background: rgba(229, 72, 77, 0.14); }
  .queue-empty { padding: 16px 12px; font-size: 13px; color: var(--muted); text-align: center; }

  @media (prefers-reduced-motion: reduce) {
    .prog-fill, .btn, .add-row input, .queue-rm { transition: none; }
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
    </section>

    <section class="card">
      <div class="card-head">
        <span class="section-title">Очередь заказов <span id="q-count" class="count">0</span></span>
        <button class="btn btn--ghost btn--compact" onclick="post('/api/clear')">Очистить</button>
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
  if (typeof sec !== 'number' || !isFinite(sec) || sec < 0) return '--:--';
  const m = Math.floor(sec / 60), s = Math.floor(sec % 60);
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}
let dockBusy = false;
async function refresh() {
  if (dockBusy) return;
  dockBusy = true;
  try {
    const s = await (await fetch('/api/state')).json();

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

    const qCount = document.getElementById('q-count');
    qCount.textContent = String(s.queue.length);
    qCount.className = s.queue.length ? 'count has-items' : 'count';

    const qList = document.getElementById('q-list');
    qList.innerHTML = s.queue.length
      ? s.queue.map((t, i) => {
          const idx = String(i + 1).padStart(2, '0');
          const prefix = t.with_clip ? 'Клип · ' : '';
          return `<li class="queue-item">` +
            `<span class="queue-idx">${idx}</span>` +
            `<span class="queue-track" title="${esc(t.title)}">${prefix}${esc(t.title)}</span>` +
            `<span class="queue-meta">@${esc(t.requester)}</span>` +
            `<button class="queue-rm" title="Удалить и вернуть баллы" onclick="post('/api/remove/${i}')">&times;</button>` +
            `</li>`;
        }).join('')
      : '<li class="queue-empty">Очередь пуста</li>';
  } catch (e) {}
  finally { dockBusy = false; }
}
refresh();
setInterval(refresh, 1000);
</script>
</body>
</html>"#;

const OVERLAY_HTML: &str = r#"<!doctype html>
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
let overlayBusy = false;
async function refresh() {
  if (overlayBusy) return;
  overlayBusy = true;
  try {
    const s = await (await fetch('/api/state')).json();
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
  } catch (e) {}
  finally { overlayBusy = false; }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn web_pages_follow_studio_graphite_unslop_tokens() {
        for (name, html) in [("dock", DOCK_HTML), ("overlay", OVERLAY_HTML)] {
            let lower = html.to_lowercase();
            assert!(!lower.contains("vokiry"), "{name} must stay strictly de-branded");
            assert!(!lower.contains("//v"), "{name} must not contain personal logo");
            assert!(!lower.contains("unbounded"), "{name} must use strict 2-family font pairing");
            assert!(!lower.contains("linear-gradient"), "{name} must have zero hue gradients");
            assert!(!lower.contains("radial-gradient"), "{name} must have zero color wash blobs");
            assert!(!lower.contains("cross--"), "{name} must have zero decorative crosshairs");
            assert!(html.contains("#67d5e8"), "{name} must use single broadcast signal accent");
            assert!(html.contains("/fonts/fonts.css"), "{name} must load self-hosted fonts");
            assert!(html.contains("border-radius: 12px"), "{name} must use 12px card radius");
        }
    }

    #[test]
    fn web_pages_have_zero_infinite_idle_animations() {
        for (name, html) in [
            ("dock", DOCK_HTML),
            ("overlay", OVERLAY_HTML),
            ("clip", CLIP_HTML),
        ] {
            assert!(
                !html.contains("infinite"),
                "{name} must have zero infinite looping animations"
            );
        }
        assert!(
            OVERLAY_HTML.contains("rgba(20, 20, 21, 0.94)"),
            "OBS overlay must use 0.94 opaque graphite backdrop for stream readability"
        );
    }

    #[test]
    fn fonts_css_exposes_only_two_families() {
        assert!(FONTS_CSS.contains("'Geologica'"));
        assert!(FONTS_CSS.contains("'JetBrains Mono'"));
        assert!(!FONTS_CSS.contains("Unbounded"));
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
            snapshot: Arc::new(Mutex::new(LiveSnapshot::default())),
            clip_hub: Arc::new(Mutex::new(ClipHub::new(false, 80))),
            cmd_tx,
            focus_tx,
            oauth_slot: Arc::new(Mutex::new(None)),
            direct_http: WebState::build_direct_http(),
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
