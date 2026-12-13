//! Headless `mpv` audio playback runner with clean skip cancellation, Split-Proxy forwarding,
//! and strict exit-code checking (so failed streams trigger automatic Channel Points refunds).

use crate::player::bins::prepend_bin_to_path;
use std::path::Path;
use std::process::Stdio;
use tokio::process::Command;
use tokio::sync::oneshot;
use tracing::{info, warn};

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlayOutcome {
    Finished,
    Skipped,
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

/// Play a single track via headless `mpv`. Returns `Ok(Finished)`, `Ok(Skipped)`, or `Err(reason)`
/// when `mpv` fails to open/stream the media (non-zero exit code).
pub async fn play_track(
    opts: &PlayOptions<'_>,
    mut skip_rx: oneshot::Receiver<()>,
) -> Result<PlayOutcome, String> {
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

    tokio::select! {
        _ = &mut skip_rx => {
            info!("mpv пропущен вручную: '{}'", opts.title);
            let _ = child.kill().await;
            let _ = child.wait().await;
            Ok(PlayOutcome::Skipped)
        }
        status_res = child.wait() => {
            let status = status_res.map_err(|e| format!("Ошибка ожидания mpv: {e}"))?;
            if status.success() {
                info!("mpv завершил трек: '{}'", opts.title);
                Ok(PlayOutcome::Finished)
            } else {
                let code = status.code().unwrap_or(-1);
                warn!("mpv завершился с ошибкой (код {code}) для '{}'", opts.title);
                Err(format!("Не удалось воспроизвести трек (mpv код {code})."))
            }
        }
    }
}
