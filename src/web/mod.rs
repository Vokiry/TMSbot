//! Lightweight local HTTP server (127.0.0.1:17455) serving OBS Custom Dock (`/dock`),
//! transparent Now Playing Browser Source Overlay (`/overlay`), and self-hosted offline fonts
//! (`/fonts/*`) in neutral Swiss Obsidian × Glacial Harmony design language.

use axum::extract::{Path, State};
use axum::http::{header, StatusCode};
use axum::response::{Html, IntoResponse, Response};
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

pub fn build_router(state: WebState) -> Router {
    Router::new()
        .route("/dock", get(dock_page))
        .route("/overlay", get(overlay_page))
        .route("/fonts/fonts.css", get(fonts_css))
        .route("/fonts/{name}", get(font_file))
        .route("/api/state", get(api_state))
        .route("/api/skip", post(api_skip))
        .route("/api/clear", post(api_clear))
        .with_state(state)
}

pub async fn start_web_server(port: u16, state: WebState) {
    let app = build_router(state);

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
<title>Twitch Music Stack — OBS Dock</title>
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
    --font-display: 'Unbounded', 'Geologica', sans-serif;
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

  .frame {
    position: relative;
    border: 1px solid var(--seam-strong);
    background: var(--seam);
    display: grid;
    gap: 1px;
  }
  .cross {
    position: absolute;
    width: 11px;
    height: 11px;
    color: var(--dim);
    pointer-events: none;
    z-index: 10;
    transition: color 140ms var(--ease);
  }
  .cross--tl { top: -6px; left: -6px; }
  .cross--tr { top: -6px; right: -6px; }
  .cross--bl { bottom: -6px; left: -6px; }
  .cross--br { bottom: -6px; right: -6px; }
  .frame:hover > .cross--tl, .frame:hover > .cross--tr { color: var(--sky); }
  .frame:hover > .cross--bl, .frame:hover > .cross--br { color: var(--mauve); }

  .cell {
    position: relative;
    background: linear-gradient(180deg, #1b1b2a 0%, #151521 100%);
    box-shadow: inset 0 1px 0 var(--specular);
    padding: 12px;
  }
  .cell--header {
    background: var(--panel);
    padding: 10px 12px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }
  .brand {
    display: inline-flex;
    align-items: center;
    gap: 8px;
    min-width: 0;
  }
  .brand-emblem {
    width: 22px;
    height: 22px;
    background: var(--oled);
    border: 1px solid var(--seam-strong);
    display: inline-flex;
    align-items: flex-end;
    justify-content: center;
    gap: 2px;
    padding: 4px;
    flex-shrink: 0;
  }
  .brand-emblem i { display: block; width: 3px; }
  .brand-emblem i:nth-child(1) { height: 7px; background: var(--sky); }
  .brand-emblem i:nth-child(2) { height: 12px; background: var(--teal); }
  .brand-emblem i:nth-child(3) { height: 9px; background: var(--mauve); }
  .brand-title {
    font-family: var(--font-mono);
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 0.07em;
    color: var(--text);
    white-space: nowrap;
  }
  .status-group {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    flex-shrink: 0;
  }

  .tag {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    padding: 2px 7px;
    font-family: var(--font-mono);
    font-size: 10px;
    font-weight: 600;
    letter-spacing: 0.06em;
    text-transform: uppercase;
    font-variant-numeric: tabular-nums;
    border: 1px solid var(--seam-strong);
    background: var(--oled);
    color: var(--muted);
  }
  .tag--ok { border-color: rgba(166, 227, 161, 0.45); background: rgba(166, 227, 161, 0.11); color: var(--green); }
  .tag--mauve { border-color: rgba(203, 166, 247, 0.45); background: rgba(203, 166, 247, 0.11); color: var(--mauve); }
  .tag--sky { border-color: rgba(137, 220, 235, 0.45); background: rgba(137, 220, 235, 0.10); color: var(--sky); }
  .tag--teal { border-color: rgba(148, 226, 213, 0.42); background: rgba(148, 226, 213, 0.10); color: var(--teal); }
  .tag--warn { border-color: rgba(249, 226, 175, 0.42); background: rgba(249, 226, 175, 0.10); color: var(--yellow); }

  .lamp { width: 6px; height: 6px; display: inline-block; background: var(--faint); flex-shrink: 0; }
  .lamp--ok { background: var(--green); }
  .lamp--mauve { background: var(--mauve); }
  .lamp--sky { background: var(--sky); }
  .lamp--warn { background: var(--yellow); }

  /* Primary Active Track Hero Cell with 1.5px Sky->Mauve Top Specular Beam */
  .cell--hero {
    background:
      radial-gradient(ellipse 85% 65% at 15% 0%, rgba(137, 220, 235, 0.08), transparent 65%),
      radial-gradient(ellipse 65% 55% at 92% 100%, rgba(203, 166, 247, 0.06), transparent 65%),
      linear-gradient(180deg, #1e1e2e 0%, #161623 100%);
    box-shadow: inset 0 1px 0 rgba(205, 214, 244, 0.09);
  }
  .cell--hero::before {
    content: "";
    position: absolute;
    top: 0; left: 0; right: 0;
    height: 1.5px;
    background: linear-gradient(90deg, var(--sky) 0%, rgba(137, 220, 235, 0.52) 45%, rgba(203, 166, 247, 0.58) 78%, transparent 100%);
    pointer-events: none;
  }

  .section-bar {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    margin-bottom: 10px;
  }
  .mono-label {
    font-family: var(--font-mono);
    font-size: 10px;
    font-weight: 600;
    letter-spacing: 0.07em;
    text-transform: uppercase;
    color: var(--dim);
  }
  .mono-label b { color: var(--sky); font-weight: 600; }

  /* Recessed #0b0b13 OLED Well */
  .oled {
    background: var(--oled);
    border: 1px solid var(--seam);
    box-shadow: var(--shadow-oled);
    padding: 10px 12px;
  }
  .np-head {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 10px;
  }
  .np-title {
    font-family: var(--font-sans);
    font-size: 14px;
    font-weight: 700;
    color: var(--text);
    line-height: 1.3;
    word-break: break-word;
  }
  .np-title.is-idle { color: var(--muted); font-weight: 500; }
  .np-meta {
    margin-top: 6px;
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 8px;
    font-family: var(--font-mono);
    font-size: 11px;
    color: var(--muted);
    font-variant-numeric: tabular-nums;
  }
  .np-meta .req { color: var(--sky); }
  .np-meta .dur { color: var(--teal); }
  .np-meta .sep { color: var(--faint); }

  /* Calm-Reactive Equalizer (flat & 0%-CPU when idle, active only when playing) */
  .eq {
    display: inline-flex;
    align-items: flex-end;
    gap: 2px;
    height: 16px;
    flex-shrink: 0;
    margin-top: 2px;
  }
  .eq span {
    width: 3px;
    height: 100%;
    background: var(--control-hover);
    transform-origin: bottom;
    transform: scaleY(0.18);
    transition: transform 220ms var(--ease), background 220ms ease;
  }
  .eq.is-playing span {
    background: var(--sky);
    animation: eq-bar var(--d, 0.85s) ease-in-out infinite;
  }
  .eq.is-playing span:nth-child(3n) { background: var(--mauve); }
  .eq.is-playing span:nth-child(4n) { background: var(--teal); }
  .eq span:nth-child(1) { --d: 0.72s; animation-delay: 0.04s; }
  .eq span:nth-child(2) { --d: 0.94s; animation-delay: 0.16s; }
  .eq span:nth-child(3) { --d: 0.66s; animation-delay: 0.24s; }
  .eq span:nth-child(4) { --d: 1.02s; animation-delay: 0.10s; }
  .eq span:nth-child(5) { --d: 0.78s; animation-delay: 0.28s; }
  @keyframes eq-bar {
    0% { transform: scaleY(0.20); }
    45% { transform: scaleY(1); }
    100% { transform: scaleY(0.30); }
  }
  @media (prefers-reduced-motion: reduce) {
    .eq.is-playing span { animation: none; transform: scaleY(0.65); }
  }

  .actions {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 8px;
    margin-top: 10px;
  }
  .btn {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 6px;
    min-height: 32px;
    padding: 6px 10px;
    border: 1px solid var(--seam-strong);
    background: linear-gradient(180deg, rgba(49, 50, 68, 0.65) 0%, rgba(30, 30, 46, 0.88) 100%);
    color: var(--text);
    font-family: var(--font-mono);
    font-size: 11px;
    font-weight: 600;
    letter-spacing: 0.05em;
    text-transform: uppercase;
    cursor: pointer;
    box-shadow: inset 0 1px 0 var(--specular);
    transition: background 140ms var(--ease), border-color 140ms var(--ease), color 140ms var(--ease), transform 90ms ease;
  }
  .btn:active { transform: translateY(1px); }
  .btn--ink {
    background: var(--text);
    border-color: var(--text);
    color: var(--ink);
    font-weight: 700;
    box-shadow: none;
  }
  .btn--ink:hover {
    background: var(--sky);
    border-color: var(--sky);
    color: var(--ink);
  }
  .btn--danger {
    background: var(--oled);
    border-color: rgba(243, 139, 168, 0.42);
    color: var(--red);
    box-shadow: none;
  }
  .btn--danger:hover {
    background: rgba(243, 139, 168, 0.14);
    border-color: var(--red);
  }

  .queue-well {
    padding: 0;
    max-height: 320px;
    overflow-y: auto;
  }
  .queue-list { list-style: none; }
  .queue-item {
    display: grid;
    grid-template-columns: 28px minmax(0, 1fr) auto;
    align-items: center;
    gap: 8px;
    padding: 8px 10px;
    border-bottom: 1px solid var(--seam);
  }
  .queue-item:last-child { border-bottom: none; }
  .queue-idx {
    font-family: var(--font-mono);
    font-size: 11px;
    font-weight: 600;
    color: var(--dim);
    font-variant-numeric: tabular-nums;
  }
  .queue-item:first-child .queue-idx { color: var(--sky); }
  .queue-track {
    min-width: 0;
    font-family: var(--font-sans);
    font-size: 12.5px;
    font-weight: 500;
    color: var(--sub1);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .queue-meta {
    font-family: var(--font-mono);
    font-size: 10.5px;
    color: var(--dim);
    font-variant-numeric: tabular-nums;
    white-space: nowrap;
  }
  .queue-meta .dur { color: var(--teal); margin-left: 6px; }
  .queue-empty {
    padding: 14px 12px;
    font-family: var(--font-mono);
    font-size: 11px;
    color: var(--faint);
    text-align: center;
  }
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
        <span class="brand-emblem" aria-hidden="true"><i></i><i></i><i></i></span>
        <span class="brand-title">MUSIC STACK</span>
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
      </div>
      <div class="actions">
        <button class="btn btn--ink" onclick="post('/api/skip')">&#9197; ПРОПУСТИТЬ</button>
        <button class="btn btn--danger" onclick="post('/api/clear')">&#10005; ОЧИСТИТЬ</button>
      </div>
    </section>

    <section class="cell">
      <div class="section-bar">
        <span class="mono-label"><b>02</b> // ОЧЕРЕДЬ ЗАКАЗОВ</span>
        <span id="q-count" class="tag">0</span>
      </div>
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
function esc(s) {
  const d = document.createElement('div');
  d.textContent = s || '';
  return d.innerHTML;
}
function fmtDur(sec) {
  if (typeof sec !== 'number' || !isFinite(sec) || sec <= 0) return '';
  const m = Math.floor(sec / 60);
  const s = Math.floor(sec % 60);
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}
async function refresh() {
  try {
    const s = await (await fetch('/api/state')).json();

    const obs = document.getElementById('obs-badge');
    if (s.obs_connected) {
      obs.className = 'tag tag--ok';
      obs.innerHTML = '<span class="lamp lamp--ok"></span>OBS';
    } else {
      obs.className = 'tag';
      obs.innerHTML = '<span class="lamp"></span>OBS OFF';
    }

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

    if (s.now_playing) {
      titleEl.textContent = s.now_playing.title;
      titleEl.className = 'np-title';
      const dur = fmtDur(s.now_playing.duration_seconds);
      subEl.innerHTML = `<span>ЗАКАЗ:</span><span class="req">@${esc(s.now_playing.requester)}</span>` +
        (dur ? `<span class="sep">/</span><span class="dur">${dur}</span>` : '');
      provEl.textContent = (s.now_playing.provider || 'MEDIA').toUpperCase();
      provEl.className = 'tag tag--teal';
      eqEl.classList.add('is-playing');
    } else {
      titleEl.textContent = 'Ничего не играет';
      titleEl.className = 'np-title is-idle';
      subEl.textContent = s.queue.length ? 'Загрузка следующего трека...' : 'Фоновая музыка активна';
      provEl.textContent = 'IDLE';
      provEl.className = 'tag';
      eqEl.classList.remove('is-playing');
    }

    const qCount = document.getElementById('q-count');
    qCount.textContent = String(s.queue.length);
    qCount.className = s.queue.length ? 'tag tag--sky' : 'tag';

    const qList = document.getElementById('q-list');
    qList.innerHTML = s.queue.length
      ? s.queue.map((t, i) => {
          const dur = fmtDur(t.duration_seconds);
          const idx = String(i + 1).padStart(2, '0');
          return `<li class="queue-item">` +
            `<span class="queue-idx">#${idx}</span>` +
            `<span class="queue-track" title="${esc(t.title)}">${esc(t.title)}</span>` +
            `<span class="queue-meta">@${esc(t.requester)}${dur ? `<span class="dur">${dur}</span>` : ''}</span>` +
            `</li>`;
        }).join('')
      : '<li class="queue-empty">Очередь пуста — ожидание заказов</li>';
  } catch (e) {}
}
refresh();
setInterval(refresh, 1500);
</script>
</body>
</html>"#;

const OVERLAY_HTML: &str = r#"<!doctype html>
<html lang="ru" data-theme="glacial-harmony" data-density="broadcast">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Twitch Music Stack — Broadcast Overlay</title>
<link rel="stylesheet" href="/fonts/fonts.css">
<style>
  :root {
    --oled: #0b0b13;
    --overlay-bg: rgba(17, 17, 27, 0.93);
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
  body {
    background: transparent;
    overflow: hidden;
    padding: 16px;
    font-family: var(--font-sans);
    -webkit-font-smoothing: antialiased;
  }

  /* 0%-CPU Idle Calm & Reactive Swiss Obsidian Broadcast Card */
  #card {
    position: relative;
    display: inline-block;
    min-width: 340px;
    max-width: 540px;
    background: var(--overlay-bg);
    border: 1px solid var(--seam-strong);
    box-shadow:
      inset 0 1px 0 rgba(205, 214, 244, 0.08),
      0 14px 34px rgba(5, 5, 11, 0.58);
    color: var(--text);
    opacity: 0;
    transform: translateY(10px);
    transition: opacity 280ms var(--ease), transform 280ms var(--ease);
    will-change: opacity, transform;
  }
  #card.show {
    opacity: 1;
    transform: translateY(0);
  }

  /* Signature 1.5px Top Specular Beam (Sky -> Mauve) */
  #card::before {
    content: "";
    position: absolute;
    top: -1px;
    left: -1px;
    right: -1px;
    height: 1.5px;
    background: linear-gradient(90deg, var(--sky) 0%, rgba(137, 220, 235, 0.55) 45%, rgba(203, 166, 247, 0.62) 82%, transparent 100%);
    pointer-events: none;
  }

  /* 4-Corner Swiss Crosshairs (+): calm dim at rest, Sky/Mauve when active */
  .cross {
    position: absolute;
    width: 11px;
    height: 11px;
    color: var(--dim);
    pointer-events: none;
    transition: color 220ms var(--ease);
  }
  .cross--tl { top: -6px; left: -6px; }
  .cross--tr { top: -6px; right: -6px; }
  .cross--bl { bottom: -6px; left: -6px; }
  .cross--br { bottom: -6px; right: -6px; }
  #card.show > .cross--tl, #card.show > .cross--tr { color: var(--sky); }
  #card.show > .cross--bl, #card.show > .cross--br { color: var(--mauve); }

  .matrix {
    display: grid;
    gap: 1px;
    background: var(--seam);
  }

  .hdr {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 14px;
    padding: 7px 12px;
    background: rgba(24, 24, 37, 0.96);
  }
  .hdr-left {
    display: inline-flex;
    align-items: center;
    gap: 8px;
  }
  /* Static 6x6 square signal lamp — zero idle pulse animation */
  .lamp {
    width: 6px;
    height: 6px;
    background: var(--sky);
    box-shadow: 0 0 8px rgba(137, 220, 235, 0.45);
    flex-shrink: 0;
  }
  .hdr-label {
    font-family: var(--font-mono);
    font-size: 10px;
    font-weight: 600;
    letter-spacing: 0.08em;
    text-transform: uppercase;
    color: var(--dim);
  }
  .hdr-label b { color: var(--sky); font-weight: 600; }

  .hdr-right {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    font-family: var(--font-mono);
    font-size: 10px;
    font-weight: 600;
    letter-spacing: 0.06em;
    text-transform: uppercase;
    font-variant-numeric: tabular-nums;
  }
  .chip {
    padding: 1px 6px;
    border: 1px solid rgba(148, 226, 213, 0.42);
    background: rgba(148, 226, 213, 0.10);
    color: var(--teal);
  }
  .chip--queue {
    border-color: rgba(203, 166, 247, 0.42);
    background: rgba(203, 166, 247, 0.10);
    color: var(--mauve);
  }
  .chip:empty { display: none; }

  .body-cell {
    padding: 10px 12px 12px;
    background: linear-gradient(180deg, rgba(30, 30, 46, 0.94) 0%, rgba(22, 22, 35, 0.96) 100%);
  }

  /* Recessed #0b0b13 OLED Well for Track Data */
  .oled {
    background: var(--oled);
    border: 1px solid var(--seam);
    border-left: 2px solid var(--sky);
    box-shadow: var(--shadow-oled);
    padding: 9px 12px;
  }

  /* One-shot reactive entrance ONLY when track changes (0% CPU at rest) */
  .oled.track-changed {
    animation: track-flash 380ms var(--ease) 1;
  }
  @keyframes track-flash {
    0% { border-left-color: var(--mauve); opacity: 0.55; transform: translateX(6px); }
    100% { border-left-color: var(--sky); opacity: 1; transform: translateX(0); }
  }
  @media (prefers-reduced-motion: reduce) {
    #card { transition: none; }
    .oled.track-changed { animation: none; }
  }

  .title {
    font-family: var(--font-sans);
    font-size: 15px;
    font-weight: 700;
    letter-spacing: -0.02em;
    line-height: 1.28;
    color: var(--text);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    max-width: 484px;
  }
  .sub {
    margin-top: 5px;
    display: flex;
    align-items: center;
    gap: 8px;
    font-family: var(--font-mono);
    font-size: 11px;
    color: var(--muted);
    font-variant-numeric: tabular-nums;
  }
  .sub .req { color: var(--sky); font-weight: 600; }
  .sub .dur { color: var(--teal); }
  .sub .sep { color: var(--faint); }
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
          <span class="hdr-label">[ <b>NOW PLAYING</b> ]</span>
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
        </div>
      </div>
    </div>
  </div>

<script>
let lastTrackKey = '';
function esc(s) {
  const d = document.createElement('div');
  d.textContent = s || '';
  return d.innerHTML;
}
function fmtDur(sec) {
  if (typeof sec !== 'number' || !isFinite(sec) || sec <= 0) return '';
  const m = Math.floor(sec / 60);
  const s = Math.floor(sec % 60);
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

      document.getElementById('title').textContent = s.now_playing.title;
      document.getElementById('provider').textContent = (s.now_playing.provider || 'MEDIA').toUpperCase();
      document.getElementById('q-chip').textContent = s.queue.length ? `+${s.queue.length} ОЧЕРЕДЬ` : '';

      const dur = fmtDur(s.now_playing.duration_seconds);
      document.getElementById('sub').innerHTML =
        `<span>ЗАКАЗ ОТ</span><span class="req">@${esc(s.now_playing.requester)}</span>` +
        (dur ? `<span class="sep">//</span><span class="dur">${dur}</span>` : '');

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
setInterval(refresh, 1500);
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
            !DOCK_HTML.contains("font-family: var(--font-display);\n    font-size: 11px;"),
            "Unbounded display font must not be used for 11px compact dock labels"
        );
    }
}
