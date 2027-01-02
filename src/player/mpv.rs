//! Headless `mpv` audio playback runner with cross-platform JSON IPC (`--input-ipc-server`):
//! - Live volume changes while a track is playing
//! - Play / Pause toggle for the requested track itself
//! - Real-time playback progress (`time-pos` / `duration`) for Slint UI, OBS Dock, and Overlay
//! - Native HTTP CONNECT proxy support + automatic `yt-dlp | mpv -` pipe for SOCKS5 proxies and
//!   stripped standalone `mpv.exe` builds on Windows
//! - Active `stderr` capture so failures surface real diagnostic reasons instead of opaque codes

use crate::player::bins::prepend_bin_to_path;
use crate::player::resolver::{
    apply_cookie_args, format_ytdlp_error, is_cookie_db_error, is_youtube_bot_error,
    YT_BOT_FALLBACK_CLIENT_ARGS,
};
use serde_json::{json, Value};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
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

pub const DYNAUDNORM_AF: &str = "lavfi=[dynaudnorm=f=200:g=15:p=0.90:m=6.0:s=12.0]";

#[derive(Debug, Clone, Copy)]
pub enum MpvControl {
    Skip,
    TogglePause,
    SetVolume(u8),
    SetNormalize(bool),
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
    pub cookies_file: Option<&'a str>,
    pub volume: u8,
    pub normalize_volume: bool,
}

pub fn is_http_proxy(proxy: &str) -> bool {
    let lower = proxy.trim().to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

pub fn is_socks_proxy(proxy: &str) -> bool {
    let lower = proxy.trim().to_ascii_lowercase();
    lower.starts_with("socks")
}

fn next_ipc_endpoint() -> String {
    let pid = std::process::id();
    let seq = IPC_COUNTER.fetch_add(1, Ordering::Relaxed);
    if cfg!(windows) {
        format!(r"\\.\pipe\tmsbot-mpv-{pid}-{seq}")
    } else {
        std::env::temp_dir()
            .join(format!("tmsbot-mpv-{pid}-{seq}.sock"))
            .to_string_lossy()
            .into_owned()
    }
}

#[cfg_attr(not(unix), allow(dead_code))]
struct IpcSocketGuard(String);

impl Drop for IpcSocketGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            let _ = std::fs::remove_file(&self.0);
        }
    }
}

struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn validate_pipe_outcome(
    mpv_ok: bool,
    ytdlp_failed: bool,
    bytes_piped: u64,
) -> Result<(), &'static str> {
    if !mpv_ok {
        return Err("mpv завершился с ошибкой");
    }
    if bytes_piped == 0 {
        return Err("поток от yt-dlp пуст (0 байт)");
    }
    if ytdlp_failed {
        return Err("yt-dlp завершился с ошибкой до конца трека");
    }
    Ok(())
}

pub fn format_ipc_command(cmd: Value, request_id: u64) -> String {
    let payload = json!({
        "command": cmd,
        "request_id": request_id,
    });
    format!("{payload}\n")
}

/// Drain an async stderr handle into a bounded UTF-8 string (last ~2 KiB) so the child process
/// never blocks on a full pipe buffer and we always have the actual error message on failure.
fn spawn_stderr_collector<R: AsyncRead + Unpin + Send + 'static>(
    mut reader: R,
) -> tokio::task::JoinHandle<String> {
    tokio::spawn(async move {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 1024];
        loop {
            match reader.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    buf.extend_from_slice(&chunk[..n]);
                    if buf.len() > 8192 {
                        let excess = buf.len() - 4096;
                        buf.drain(..excess);
                    }
                }
            }
        }
        String::from_utf8_lossy(&buf).trim().to_string()
    })
}

fn last_meaningful_line(stderr: &str) -> Option<String> {
    stderr
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .map(|s| {
            let truncated: String = s.chars().take(140).collect();
            truncated
        })
}

/// Play a single track via headless `mpv` with live JSON IPC control and progress telemetry.
///
/// - When a SOCKS5 proxy is required, streams via `yt-dlp -f bestaudio/best -o - | mpv -` because
///   FFmpeg/`mpv --http-proxy` only supports HTTP proxies (passing `socks5h://` causes mpv exit 2).
/// - Otherwise tries direct `mpv` + `ytdl_hook`, and automatically falls back to the `yt-dlp`
///   pipe if direct playback fails (e.g., standalone `mpv.exe` without working Lua/ytdl_hook).
pub async fn play_track(
    opts: &PlayOptions<'_>,
    mut ctrl_rx: mpsc::UnboundedReceiver<MpvControl>,
    progress_tx: mpsc::UnboundedSender<PlaybackProgress>,
) -> Result<PlayOutcome, String> {
    let active_proxy = opts
        .requires_proxy
        .then_some(opts.proxy_url)
        .flatten()
        .map(str::trim)
        .filter(|p| !p.is_empty());

    // FFmpeg / mpv --http-proxy rejects socks5/socks5h URLs (exit code 2).
    // Stream through yt-dlp -> mpv stdin so yt-dlp handles SOCKS5 + deno + cookies natively.
    if active_proxy.is_some_and(is_socks_proxy) {
        info!(
            "SOCKS5-прокси для '{}': запускаю через yt-dlp | mpv",
            opts.title
        );
        return play_via_ytdlp_pipe(opts, active_proxy, &mut ctrl_rx, &progress_tx).await;
    }

    match play_via_mpv_direct(opts, active_proxy, &mut ctrl_rx, &progress_tx).await {
        Ok(outcome) => Ok(outcome),
        Err(direct_err) => {
            warn!(
                "Прямой запуск mpv не удался ({direct_err}) — пробую fallback через yt-dlp | mpv"
            );
            play_via_ytdlp_pipe(opts, active_proxy, &mut ctrl_rx, &progress_tx)
                .await
                .map_err(|pipe_err| format!("{pipe_err} (прямой mpv: {direct_err})"))
        }
    }
}

async fn play_via_mpv_direct(
    opts: &PlayOptions<'_>,
    active_proxy: Option<&str>,
    ctrl_rx: &mut mpsc::UnboundedReceiver<MpvControl>,
    progress_tx: &mpsc::UnboundedSender<PlaybackProgress>,
) -> Result<PlayOutcome, String> {
    let ipc_path = next_ipc_endpoint();
    #[cfg(unix)]
    let _ = std::fs::remove_file(&ipc_path);
    let _sock_guard = IpcSocketGuard(ipc_path.clone());

    let mut ytdl_opts = Vec::new();
    if opts.force_ipv4 {
        ytdl_opts.push("force-ipv4=".to_string());
    }
    if let Some(proxy) = active_proxy {
        ytdl_opts.push(format!("proxy={proxy}"));
    } else {
        ytdl_opts.push("proxy=".to_string());
    }
    if let Some(file) = opts.cookies_file
        && !file.trim().is_empty()
    {
        ytdl_opts.push(format!("cookies={}", file.trim().replace('\\', "/")));
    } else if let Some(browser) = opts.cookies_browser
        && !browser.trim().is_empty()
    {
        ytdl_opts.push(format!("cookies-from-browser={}", browser.trim()));
    }

    // Forward slashes avoid Windows backslash escaping issues inside mpv --script-opts
    let ytdl_path_clean = opts.yt_dlp_path.replace('\\', "/");

    let mut cmd = Command::new(opts.mpv_path);
    cmd.args([
        "--no-video",
        "--no-terminal",
        "--msg-level=all=error",
        "--ytdl=yes",
        "--ytdl-format=bestaudio/best",
        &format!("--input-ipc-server={ipc_path}"),
        &format!("--volume={}", opts.volume.min(100)),
        &format!("--script-opts=ytdl_hook-ytdl_path={ytdl_path_clean}"),
        &format!("--force-media-title={}", opts.title),
    ]);

    if opts.normalize_volume {
        cmd.arg(format!("--af={DYNAUDNORM_AF}"));
    }
    if !ytdl_opts.is_empty() {
        cmd.arg(format!("--ytdl-raw-options={}", ytdl_opts.join(",")));
    }
    if let Some(proxy) = active_proxy
        && is_http_proxy(proxy)
    {
        cmd.arg(format!("--http-proxy={proxy}"));
    }

    cmd.arg("--")
        .arg(opts.url)
        .env("PATH", prepend_bin_to_path(opts.bin_dir))
        .env_remove("ALL_PROXY")
        .env_remove("all_proxy")
        .env_remove("HTTPS_PROXY")
        .env_remove("https_proxy")
        .env_remove("HTTP_PROXY")
        .env_remove("http_proxy")
        .kill_on_drop(true)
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

    let stderr_task = child.stderr.take().map(spawn_stderr_collector);

    let (ipc_stop_tx, ipc_stop_rx) = tokio::sync::oneshot::channel::<()>();
    let (ipc_cmd_tx, ipc_cmd_rx) = mpsc::unbounded_channel::<MpvControl>();
    let ipc_path_task = ipc_path.clone();
    let progress_tx_clone = progress_tx.clone();

    let mut ipc_task_guard = AbortOnDrop(tokio::spawn(async move {
        run_ipc_loop(ipc_path_task, ipc_cmd_rx, progress_tx_clone, ipc_stop_rx).await;
    }));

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
                        let stderr = match stderr_task {
                            Some(t) => t.await.unwrap_or_default(),
                            None => String::new(),
                        };
                        if let Some(detail) = last_meaningful_line(&stderr) {
                            warn!("mpv завершился с кодом {code} для '{}': {detail}", opts.title);
                            break Err(format!("mpv код {code}: {detail}"));
                        } else {
                            warn!("mpv завершился с кодом {code} для '{}'", opts.title);
                            break Err(format!("mpv код {code}"));
                        }
                    }
                    Err(e) => break Err(e),
                }
            }
        }
    };

    let _ = ipc_stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_millis(500), &mut ipc_task_guard.0).await;

    outcome
}

/// Robust streaming pipeline: `yt-dlp -f bestaudio/best -o - <url>` piped into `mpv -`.
/// Works with SOCKS5/HTTP/TLS-Split proxies and even with bare standalone `mpv.exe`.
/// Includes one automatic retry on YouTube bot-check (without cookies) or DPAPI cookie errors.
async fn play_via_ytdlp_pipe(
    opts: &PlayOptions<'_>,
    active_proxy: Option<&str>,
    ctrl_rx: &mut mpsc::UnboundedReceiver<MpvControl>,
    progress_tx: &mpsc::UnboundedSender<PlaybackProgress>,
) -> Result<PlayOutcome, String> {
    let mut use_cookies = true;
    let mut extractor_args: Option<&str> = None;
    let mut retried = false;

    loop {
        let ipc_path = next_ipc_endpoint();
        #[cfg(unix)]
        let _ = std::fs::remove_file(&ipc_path);
        let _sock_guard = IpcSocketGuard(ipc_path.clone());

        let path_env = prepend_bin_to_path(opts.bin_dir);

        let mut ytdlp_cmd = Command::new(opts.yt_dlp_path);
        ytdlp_cmd.args([
            "--no-warnings",
            "--no-playlist",
            "-f",
            "bestaudio/best",
            "-o",
            "-",
        ]);
        if opts.force_ipv4 {
            ytdlp_cmd.arg("-4");
        }
        if let Some(proxy) = active_proxy {
            ytdlp_cmd.args(["--proxy", proxy]);
        } else {
            ytdlp_cmd.args(["--proxy", ""]);
        }
        if use_cookies {
            apply_cookie_args(&mut ytdlp_cmd, opts.cookies_file, opts.cookies_browser);
        }
        if let Some(ext_args) = extractor_args {
            ytdlp_cmd.args(["--extractor-args", ext_args]);
        }
        ytdlp_cmd
            .args(["--", opts.url])
            .env("PATH", &path_env)
            .env_remove("ALL_PROXY")
            .env_remove("all_proxy")
            .env_remove("HTTPS_PROXY")
            .env_remove("https_proxy")
            .env_remove("HTTP_PROXY")
            .env_remove("http_proxy")
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        #[cfg(windows)]
        {
            ytdlp_cmd.creation_flags(CREATE_NO_WINDOW);
        }

        let mut mpv_cmd = Command::new(opts.mpv_path);
        mpv_cmd.args([
            "--no-video",
            "--no-terminal",
            "--msg-level=all=error",
            "--cache=yes",
            "--demuxer-max-bytes=32MiB",
            &format!("--input-ipc-server={ipc_path}"),
            &format!("--volume={}", opts.volume.min(100)),
            &format!("--force-media-title={}", opts.title),
        ]);
        if opts.normalize_volume {
            mpv_cmd.arg(format!("--af={DYNAUDNORM_AF}"));
        }
        mpv_cmd
            .arg("-")
            .env("PATH", &path_env)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        #[cfg(windows)]
        {
            mpv_cmd.creation_flags(CREATE_NO_WINDOW);
        }

        info!("yt-dlp | mpv старт: '{}' ({})", opts.title, opts.url);
        let mut ytdlp = ytdlp_cmd
            .spawn()
            .map_err(|e| format!("Не удалось запустить yt-dlp ({}): {e}", opts.yt_dlp_path))?;
        let mut mpv = match mpv_cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                let _ = ytdlp.kill().await;
                let _ = ytdlp.wait().await;
                return Err(format!("Не удалось запустить mpv ({}): {e}", opts.mpv_path));
            }
        };

        let ytdlp_stderr_task = ytdlp.stderr.take().map(spawn_stderr_collector);
        let mpv_stderr_task = mpv.stderr.take().map(spawn_stderr_collector);

        let ytdlp_out = ytdlp.stdout.take();
        let mpv_in = mpv.stdin.take();
        let bytes_piped = Arc::new(AtomicU64::new(0));
        let bytes_piped_task = Arc::clone(&bytes_piped);
        let mut pipe_task = AbortOnDrop(tokio::spawn(async move {
            if let (Some(mut out), Some(mut inp)) = (ytdlp_out, mpv_in) {
                if let Ok(copied) = tokio::io::copy(&mut out, &mut inp).await {
                    bytes_piped_task.store(copied, Ordering::Relaxed);
                }
                let _ = inp.shutdown().await;
            }
        }));

        let (ipc_stop_tx, ipc_stop_rx) = tokio::sync::oneshot::channel::<()>();
        let (ipc_cmd_tx, ipc_cmd_rx) = mpsc::unbounded_channel::<MpvControl>();
        let ipc_path_task = ipc_path.clone();
        let progress_tx_clone = progress_tx.clone();

        let mut ipc_task_guard = AbortOnDrop(tokio::spawn(async move {
            run_ipc_loop(ipc_path_task, ipc_cmd_rx, progress_tx_clone, ipc_stop_rx).await;
        }));

        enum PipeStep {
            Done(Result<PlayOutcome, String>),
            RetryNoCookies,
        }

        let step = loop {
            tokio::select! {
                maybe_ctrl = ctrl_rx.recv() => {
                    match maybe_ctrl {
                        Some(MpvControl::Skip) | None => {
                            info!("yt-dlp | mpv пропущен вручную: '{}'", opts.title);
                            let _ = ytdlp.kill().await;
                            let _ = mpv.kill().await;
                            let _ = ytdlp.wait().await;
                            let _ = mpv.wait().await;
                            break PipeStep::Done(Ok(PlayOutcome::Skipped));
                        }
                        Some(other) => {
                            let _ = ipc_cmd_tx.send(other);
                        }
                    }
                }
                status_res = mpv.wait() => {
                    // Check yt-dlp exit status BEFORE killing it so crashes/403s aren't masked as Finished.
                    let ytdlp_status = ytdlp.try_wait().ok().flatten();
                    if ytdlp_status.is_none() {
                        let _ = ytdlp.kill().await;
                        let _ = ytdlp.wait().await;
                    }
                    let _ = tokio::time::timeout(Duration::from_millis(300), &mut pipe_task.0).await;
                    let total_bytes = bytes_piped.load(Ordering::Relaxed);

                    match status_res {
                        Ok(st) => {
                            let ytdlp_failed = ytdlp_status.is_some_and(|ys| !ys.success());
                            if let Err(reason) = validate_pipe_outcome(st.success(), ytdlp_failed, total_bytes) {
                                let code = st.code().unwrap_or(-1);
                                let mpv_err = match mpv_stderr_task {
                                    Some(t) => t.await.unwrap_or_default(),
                                    None => String::new(),
                                };
                                let ytdlp_err = match ytdlp_stderr_task {
                                    Some(t) => t.await.unwrap_or_default(),
                                    None => String::new(),
                                };

                                let has_cookies = opts.cookies_file.is_some_and(|s| !s.trim().is_empty())
                                    || opts.cookies_browser.is_some_and(|s| !s.trim().is_empty());
                                if !retried
                                    && total_bytes == 0
                                    && opts.requires_proxy
                                    && (is_cookie_db_error(&ytdlp_err)
                                        || (is_youtube_bot_error(&ytdlp_err) && !has_cookies))
                                {
                                    warn!("yt-dlp | mpv: bot-check / ошибка cookies — повторяю с fallback player_client");
                                    break PipeStep::RetryNoCookies;
                                }

                                let detail = if !ytdlp_err.trim().is_empty() {
                                    Some(format_ytdlp_error(&ytdlp_err))
                                } else {
                                    last_meaningful_line(&mpv_err)
                                };
                                if let Some(d) = detail {
                                    warn!("yt-dlp | mpv ошибка ({reason}, код {code}, {total_bytes} Б) для '{}': {d} [raw: {}]", opts.title, ytdlp_err.trim());
                                    break PipeStep::Done(Err(format!("Не удалось проиграть трек ({reason}): {d}")));
                                }
                                warn!("yt-dlp | mpv ошибка ({reason}, код {code}, {total_bytes} Б) для '{}'", opts.title);
                                break PipeStep::Done(Err(format!("Не удалось проиграть трек ({reason}).")));
                            }
                            info!("yt-dlp | mpv завершил трек: '{}' ({total_bytes} Б)", opts.title);
                            break PipeStep::Done(Ok(PlayOutcome::Finished));
                        }
                        Err(e) => break PipeStep::Done(Err(format!("Ошибка ожидания mpv: {e}"))),
                    }
                }
            }
        };

        pipe_task.0.abort();
        let _ = ipc_stop_tx.send(());
        let _ = tokio::time::timeout(Duration::from_millis(500), &mut ipc_task_guard.0).await;

        match step {
            PipeStep::Done(res) => return res,
            PipeStep::RetryNoCookies => {
                retried = true;
                use_cookies = false;
                extractor_args = Some(YT_BOT_FALLBACK_CLIENT_ARGS);
            }
        }
    }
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
                    MpvControl::SetNormalize(on) => {
                        json!(["set_property", "af", if on { DYNAUDNORM_AF } else { "" }])
                    }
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
    fn detects_http_vs_socks_proxy_schemes() {
        assert!(is_http_proxy("http://127.0.0.1:8080"));
        assert!(is_http_proxy("HTTPS://127.0.0.1:8443"));
        assert!(!is_http_proxy("socks5h://127.0.0.1:10808"));
        assert!(is_socks_proxy("socks5h://127.0.0.1:10808"));
        assert!(is_socks_proxy("socks5://127.0.0.1:10808"));
        assert!(!is_socks_proxy("http://127.0.0.1:8080"));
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

    #[test]
    fn validates_pipe_outcome_against_empty_stream_and_ytdlp_failure() {
        assert!(validate_pipe_outcome(true, false, 1024).is_ok());
        assert!(validate_pipe_outcome(true, false, 0).is_err());
        assert!(validate_pipe_outcome(true, true, 1024).is_err());
        assert!(validate_pipe_outcome(false, false, 1024).is_err());
    }

    #[test]
    fn formats_dynaudnorm_af_ipc_command() {
        assert!(DYNAUDNORM_AF.contains("dynaudnorm="));
        let msg = format_ipc_command(json!(["set_property", "af", DYNAUDNORM_AF]), 7);
        let parsed: Value = serde_json::from_str(msg.trim()).unwrap();
        assert_eq!(parsed["request_id"], 7);
        assert_eq!(parsed["command"][0], "set_property");
        assert_eq!(parsed["command"][1], "af");
        assert_eq!(parsed["command"][2], DYNAUDNORM_AF);
    }
}
