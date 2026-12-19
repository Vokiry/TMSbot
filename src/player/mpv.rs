//! Headless `mpv` audio playback runner with cross-platform JSON IPC (`--input-ipc-server`):
//! - Live volume changes while a track is playing
//! - Play / Pause toggle for the requested track itself
//! - Real-time playback progress (`time-pos` / `duration`) for Slint UI, OBS Dock, and Overlay
//! - Clean skip cancellation and strict exit-code error checking for automatic Channel Points refunds

use crate::player::bins::prepend_bin_to_path;
use serde_json::{json, Value};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

static IPC_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlayOutcome {
    Finished,
    Skipped,
}

#[derive(Debug, Clone, Copy)]
pub enum MpvControl {
    Skip,
    TogglePause,
    SetVolume(u8),
}

#[derive(Debug, Clone, Copy, Default)]
pub struct PlaybackProgress {
    pub elapsed_seconds: u64,
    pub duration_seconds: Option<u64>,
    pub paused: bool,
}

#[derive(Debug, Clone)]
pub struct PlayOptions<'a> {
    pub mpv_path: &'a str,
    pub yt_dlp_path: &'a str,
    pub bin_dir: &'a Path,
    pub url: &'a str,
    pub title: &'a str,
    pub requires_proxy: bool,
    pub proxy_url: Option<&'a str>,
    pub force_ipv4: bool,
    pub cookies_browser: Option<&'a str>,
    pub volume: u8,
}

fn next_ipc_endpoint() -> String {
    let pid = std::process::id();
    let seq = IPC_COUNTER.fetch_add(1, Ordering::Relaxed);
    if cfg!(windows) {
        format!(r"\\.\pipe\twitch-musicbot-mpv-{pid}-{seq}")
    } else {
        std::env::temp_dir()
            .join(format!("twitch-musicbot-mpv-{pid}-{seq}.sock"))
            .to_string_lossy()
            .into_owned()
    }
}

pub fn format_ipc_command(cmd: Value, request_id: u64) -> String {
    let payload = json!({
        "command": cmd,
        "request_id": request_id,
    });
    format!("{payload}\n")
}

/// Play a single track via headless `mpv` with live JSON IPC control and progress telemetry.
pub async fn play_track(
    opts: &PlayOptions<'_>,
    mut ctrl_rx: mpsc::UnboundedReceiver<MpvControl>,
    progress_tx: mpsc::UnboundedSender<PlaybackProgress>,
) -> Result<PlayOutcome, String> {
    let ipc_path = next_ipc_endpoint();
    #[cfg(unix)]
    let _ = std::fs::remove_file(&ipc_path);

    let mut ytdl_opts = Vec::new();
    if opts.force_ipv4 {
        ytdl_opts.push("force-ipv4=".to_string());
    }
    if opts.requires_proxy
        && let Some(proxy) = opts.proxy_url
        && !proxy.trim().is_empty()
    {
        ytdl_opts.push(format!("proxy={}", proxy.trim()));
    }
    if let Some(browser) = opts.cookies_browser
        && !browser.trim().is_empty()
    {
        ytdl_opts.push(format!("cookies-from-browser={}", browser.trim()));
    }

    let mut cmd = Command::new(opts.mpv_path);
    cmd.args([
        "--no-video",
        "--really-quiet",
        "--no-terminal",
        &format!("--input-ipc-server={ipc_path}"),
        &format!("--volume={}", opts.volume.min(100)),
        &format!("--script-opts=ytdl_hook-ytdl_path={}", opts.yt_dlp_path),
        &format!("--force-media-title={}", opts.title),
    ]);

    if !ytdl_opts.is_empty() {
        cmd.arg(format!("--ytdl-raw-options={}", ytdl_opts.join(",")));
    }
    if opts.requires_proxy
        && let Some(proxy) = opts.proxy_url
        && !proxy.trim().is_empty()
    {
        cmd.arg(format!("--http-proxy={}", proxy.trim()));
    }

    cmd.arg("--")
        .arg(opts.url)
        .env("PATH", prepend_bin_to_path(opts.bin_dir))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());

    #[cfg(windows)]
    {
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    info!("mpv старт: '{}' ({})", opts.title, opts.url);
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("Не удалось запустить mpv ({}): {e}", opts.mpv_path))?;

    let (ipc_stop_tx, ipc_stop_rx) = tokio::sync::oneshot::channel::<()>();
    let (ipc_cmd_tx, ipc_cmd_rx) = mpsc::unbounded_channel::<MpvControl>();
    let ipc_path_task = ipc_path.clone();

    let ipc_task = tokio::spawn(async move {
        run_ipc_loop(ipc_path_task, ipc_cmd_rx, progress_tx, ipc_stop_rx).await;
    });

    let outcome = loop {
        tokio::select! {
            maybe_ctrl = ctrl_rx.recv() => {
                match maybe_ctrl {
                    Some(MpvControl::Skip) | None => {
                        info!("mpv пропущен вручную: '{}'", opts.title);
                        let _ = child.kill().await;
                        let _ = child.wait().await;
                        break Ok(PlayOutcome::Skipped);
                    }
                    Some(other) => {
                        let _ = ipc_cmd_tx.send(other);
                    }
                }
            }
            status_res = child.wait() => {
                let status = status_res.map_err(|e| format!("Ошибка ожидания mpv: {e}"));
                match status {
                    Ok(st) if st.success() => {
                        info!("mpv завершил трек: '{}'", opts.title);
                        break Ok(PlayOutcome::Finished);
                    }
                    Ok(st) => {
                        let code = st.code().unwrap_or(-1);
                        warn!("mpv завершился с ошибкой (код {code}) для '{}'", opts.title);
                        break Err(format!("Не удалось воспроизвести трек (mpv код {code})."));
                    }
                    Err(e) => break Err(e),
                }
            }
        }
    };

    let _ = ipc_stop_tx.send(());
    let _ = ipc_task.await;
    #[cfg(unix)]
    let _ = std::fs::remove_file(&ipc_path);

    outcome
}

async fn run_ipc_loop(
    ipc_path: String,
    mut cmd_rx: mpsc::UnboundedReceiver<MpvControl>,
    progress_tx: mpsc::UnboundedSender<PlaybackProgress>,
    mut stop_rx: tokio::sync::oneshot::Receiver<()>,
) {
    // Wait up to 8 seconds for mpv to create its IPC socket/pipe
    let mut conn = None;
    for _ in 0..40 {
        tokio::select! {
            _ = &mut stop_rx => return,
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
        if let Ok(stream) = connect_ipc(&ipc_path).await {
            conn = Some(stream);
            break;
        }
    }
    let Some(stream) = conn else {
        debug!("mpv IPC недоступен ({ipc_path}) — продолжаю без живого прогресса");
        return;
    };

    let (reader, mut writer) = tokio::io::split(stream);
    let mut lines = BufReader::new(reader).lines();
    let mut poll_tick = tokio::time::interval(Duration::from_millis(500));
    let mut state = PlaybackProgress::default();
    let mut req_id = 10u64;

    loop {
        tokio::select! {
            _ = &mut stop_rx => break,
            Some(ctrl) = cmd_rx.recv() => {
                let cmd_val = match ctrl {
                    MpvControl::SetVolume(v) => json!(["set_property", "volume", v.min(100)]),
                    MpvControl::TogglePause => json!(["cycle", "pause"]),
                    MpvControl::Skip => break,
                };
                req_id += 1;
                if writer.write_all(format_ipc_command(cmd_val, req_id).as_bytes()).await.is_err() {
                    break;
                }
            }
            _ = poll_tick.tick() => {
                // Request time-pos (id 1), duration (id 2), pause (id 3)
                let batch = format!(
                    "{}{}{}",
                    format_ipc_command(json!(["get_property", "time-pos"]), 1),
                    format_ipc_command(json!(["get_property", "duration"]), 2),
                    format_ipc_command(json!(["get_property", "pause"]), 3),
                );
                if writer.write_all(batch.as_bytes()).await.is_err() {
                    break;
                }
            }
            line_res = lines.next_line() => {
                let Ok(Some(line)) = line_res else { break };
                if let Some(updated) = apply_ipc_reply(&line, &mut state) && updated {
                    let _ = progress_tx.send(state);
                }
            }
        }
    }
}

fn apply_ipc_reply(line: &str, state: &mut PlaybackProgress) -> Option<bool> {
    let v: Value = serde_json::from_str(line).ok()?;
    let id = v.get("request_id").and_then(Value::as_u64)?;
    if v.get("error").and_then(Value::as_str) != Some("success") {
        return None;
    }
    let data = v.get("data")?;
    match id {
        1 => {
            if let Some(pos) = data.as_f64() {
                state.elapsed_seconds = pos.max(0.0) as u64;
                return Some(true);
            }
        }
        2 => {
            if let Some(dur) = data.as_f64() && dur > 0.0 {
                state.duration_seconds = Some(dur as u64);
                return Some(true);
            }
        }
        3 => {
            if let Some(p) = data.as_bool() {
                state.paused = p;
                return Some(true);
            }
        }
        _ => {}
    }
    None
}

#[cfg(unix)]
async fn connect_ipc(path: &str) -> std::io::Result<tokio::net::UnixStream> {
    tokio::net::UnixStream::connect(path).await
}

#[cfg(windows)]
async fn connect_ipc(path: &str) -> std::io::Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    tokio::net::windows::named_pipe::ClientOptions::new().open(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_valid_mpv_ipc_json_command() {
        let msg = format_ipc_command(json!(["set_property", "volume", 75]), 42);
        assert!(msg.ends_with('\n'));
        let parsed: Value = serde_json::from_str(msg.trim()).unwrap();
        assert_eq!(parsed["request_id"], 42);
        assert_eq!(parsed["command"][0], "set_property");
        assert_eq!(parsed["command"][2], 75);
    }

    #[test]
    fn parses_mpv_progress_replies() {
        let mut st = PlaybackProgress::default();
        assert_eq!(
            apply_ipc_reply(r#"{"data":65.4,"request_id":1,"error":"success"}"#, &mut st),
            Some(true)
        );
        assert_eq!(
            apply_ipc_reply(r#"{"data":210.0,"request_id":2,"error":"success"}"#, &mut st),
            Some(true)
        );
        assert_eq!(
            apply_ipc_reply(r#"{"data":true,"request_id":3,"error":"success"}"#, &mut st),
            Some(true)
        );
        assert_eq!(st.elapsed_seconds, 65);
        assert_eq!(st.duration_seconds, Some(210));
        assert!(st.paused);
    }
}
