//! RU-resilient multi-source track parser & yt-dlp metadata resolver.
//!
//! Supports direct links from:
//! - YouTube (`youtube.com`, `youtu.be`, `m.youtube.com`, `music.youtube.com`, `/shorts/`, `/embed/`) -> Split-Proxy
//! - VK Video (`vkvideo.ru`, `vk.com/video...`) -> Direct in RU
//! - Rutube (`rutube.ru/video/...`) -> Direct in RU
//! - SoundCloud (`soundcloud.com/...`) -> Split-Proxy
//! - Optional text search (`Artist - Track` -> `ytsearch1:...`) -> Split-Proxy

use crate::player::bins::prepend_bin_to_path;
use serde_json::Value;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;
use tracing::warn;
use url::Url;

pub const YT_BOT_FALLBACK_CLIENT_ARGS: &str = "youtube:player_client=android_vr,tv_embedded,mweb";

pub fn is_youtube_bot_error(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    if lower.contains("confirm your age") || lower.contains("age-restricted") {
        return false;
    }
    lower.contains("confirm you're not a bot")
        || lower.contains("confirm youre not a bot")
        || lower.contains("not a bot")
        || lower.contains("sign in to confirm")
}

pub fn is_cookie_db_error(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    (lower.contains("could not copy") && lower.contains("cookie"))
        || lower.contains("failed to decrypt with dpapi")
        || lower.contains("dpapi")
}

fn strip_urls(s: &str) -> String {
    s.split_whitespace()
        .filter(|tok| !tok.starts_with("http://") && !tok.starts_with("https://"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Convert raw `yt-dlp` stderr into a concise Russian diagnostic suitable for Twitch chat
/// (never leaking wiki URLs or multi-line stack traces).
pub fn format_ytdlp_error(stderr: &str) -> String {
    if is_youtube_bot_error(stderr) {
        return "YouTube запросил проверку на бота (укажите cookies.txt / Firefox в настройках сети или смените прокси).".to_string();
    }
    if is_cookie_db_error(stderr) {
        return "Не удалось прочитать cookies браузера (на Windows закройте браузер или укажите файл cookies.txt).".to_string();
    }
    let lower = stderr.to_ascii_lowercase();
    if lower.contains("sign in to confirm your age") || lower.contains("age-restricted") {
        return "Видео с ограничением 18+ (укажите cookies в настройках сети).".to_string();
    }
    if lower.contains("private video")
        || lower.contains("video unavailable")
        || lower.contains("has been removed")
        || lower.contains("copyright")
        || lower.contains("not available in your country")
    {
        return "Видео недоступно (удалено, приватное или заблокировано в регионе).".to_string();
    }

    let raw_line = stderr
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| l.starts_with("ERROR:"))
        .or_else(|| stderr.lines().rev().map(str::trim).find(|l| !l.is_empty()))
        .unwrap_or("ошибка yt-dlp");
    let cleaned = strip_urls(raw_line);
    let truncated: String = cleaned.chars().take(120).collect();
    if truncated.is_empty() {
        "ошибка yt-dlp".to_string()
    } else {
        truncated
    }
}

pub(crate) fn apply_cookie_args(
    cmd: &mut Command,
    cookies_file: Option<&str>,
    cookies_browser: Option<&str>,
) {
    if let Some(file) = cookies_file.map(str::trim).filter(|s| !s.is_empty()) {
        cmd.args(["--cookies", file]);
    } else if let Some(browser) = cookies_browser.map(str::trim).filter(|s| !s.is_empty()) {
        cmd.args(["--cookies-from-browser", browser]);
    }
}

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaProvider {
    YouTube,
    VkVideo,
    Rutube,
    SoundCloud,
    TextSearch,
}

impl MediaProvider {
    pub fn label(self) -> &'static str {
        match self {
            Self::YouTube => "YouTube",
            Self::VkVideo => "VK Video",
            Self::Rutube => "Rutube",
            Self::SoundCloud => "SoundCloud",
            Self::TextSearch => "Поиск YouTube",
        }
    }

    pub fn requires_proxy(self) -> bool {
        matches!(self, Self::YouTube | Self::SoundCloud | Self::TextSearch)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedRequest {
    pub provider: MediaProvider,
    /// Canonical URL or `ytsearch1:...` query passed to `yt-dlp`.
    pub target: String,
    pub is_youtube_short: bool,
}

#[derive(Debug, Clone)]
pub struct ResolvedTrack {
    pub title: String,
    pub url: String,
    pub duration_seconds: Option<u64>,
    pub provider: MediaProvider,
    pub uploader: Option<String>,
    pub view_count: Option<u64>,
    pub age_limit: Option<u64>,
}

/// Extract a valid 11-character YouTube video ID and whether the URL is a `/shorts/` link.
fn extract_youtube_video_info(input: &str) -> Option<(String, bool)> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return None;
    }
    let with_scheme = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("https://{trimmed}")
    };

    let parsed = Url::parse(&with_scheme).ok()?;
    let host = parsed.host_str()?.to_ascii_lowercase();
    let is_yt = host == "youtu.be"
        || host == "youtube.com"
        || host.ends_with(".youtube.com");
    if !is_yt {
        return None;
    }

    let path = parsed.path();
    if host == "youtu.be" {
        let id = path.trim_start_matches('/').split('/').next()?;
        return is_valid_yt_id(id).then(|| (id.to_string(), false));
    }

    if path == "/watch" || path == "/watch/" {
        for (k, v) in parsed.query_pairs() {
            if k == "v" && is_valid_yt_id(&v) {
                return Some((v.into_owned(), false));
            }
        }
        return None;
    }

    for prefix in ["/shorts/", "/embed/", "/v/"] {
        if let Some(rest) = path.strip_prefix(prefix) {
            let id = rest.split('/').next()?;
            return is_valid_yt_id(id).then(|| (id.to_string(), prefix == "/shorts/"));
        }
    }

    None
}

fn strip_tracking_query_params(url: &mut Url) {
    let kept: Vec<(String, String)> = url
        .query_pairs()
        .filter(|(k, _)| {
            let lower = k.to_ascii_lowercase();
            !matches!(lower.as_str(), "si" | "fbclid" | "yclid" | "feature" | "ref")
                && !lower.starts_with("utm_")
        })
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    if kept.is_empty() {
        url.set_query(None);
    } else {
        let mut pairs = url.query_pairs_mut();
        pairs.clear();
        for (k, v) in kept {
            pairs.append_pair(&k, &v);
        }
    }
    url.set_fragment(None);
}

fn is_valid_yt_id(id: &str) -> bool {
    id.len() == 11
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Parse user input (channel points text or `!sr` argument) into a normalized target.
pub fn parse_request_input(input: &str, allow_text_search: bool) -> Result<ParsedRequest, String> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err("Укажите ссылку на трек (YouTube, VK Video, Rutube, SoundCloud) или название.".into());
    }

    // 1. Try YouTube first (normalizes & strips playlists)
    if let Some((vid, is_short)) = extract_youtube_video_info(trimmed) {
        return Ok(ParsedRequest {
            provider: MediaProvider::YouTube,
            target: format!("https://www.youtube.com/watch?v={vid}"),
            is_youtube_short: is_short,
        });
    }

    // 2. Try other supported URLs (VK Video, Rutube, SoundCloud)
    let maybe_url = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        Url::parse(trimmed).ok()
    } else if !trimmed.contains(char::is_whitespace) && trimmed.contains('.') {
        Url::parse(&format!("https://{trimmed}")).ok()
    } else {
        None
    };

    if let Some(mut parsed) = maybe_url
        && let Some(host) = parsed.host_str().map(str::to_ascii_lowercase)
    {
        if host == "vkvideo.ru"
            || host.ends_with(".vkvideo.ru")
            || ((host == "vk.com" || host == "m.vk.com") && parsed.path().contains("video"))
        {
            strip_tracking_query_params(&mut parsed);
            return Ok(ParsedRequest {
                provider: MediaProvider::VkVideo,
                target: parsed.to_string(),
                is_youtube_short: false,
            });
        }
        if host == "rutube.ru" || host.ends_with(".rutube.ru") {
            strip_tracking_query_params(&mut parsed);
            return Ok(ParsedRequest {
                provider: MediaProvider::Rutube,
                target: parsed.to_string(),
                is_youtube_short: false,
            });
        }
        if host == "soundcloud.com" || host.ends_with(".soundcloud.com") {
            strip_tracking_query_params(&mut parsed);
            return Ok(ParsedRequest {
                provider: MediaProvider::SoundCloud,
                target: parsed.to_string(),
                is_youtube_short: false,
            });
        }
        return Err("Поддерживаются ссылки: YouTube, VK Video, Rutube и SoundCloud.".into());
    }

    // 3. Text search fallback
    if allow_text_search && trimmed.chars().count() >= 3 {
        return Ok(ParsedRequest {
            provider: MediaProvider::TextSearch,
            target: format!("ytsearch1:{trimmed}"),
            is_youtube_short: false,
        });
    }

    Err("Нужна ссылка на YouTube, VK Video, Rutube или SoundCloud.".into())
}

/// Validate a parsed request against configured platform toggles and Shorts restriction.
pub fn check_source_policy(
    parsed: &ParsedRequest,
    cfg: &crate::config::TwitchConfig,
) -> Result<(), String> {
    match parsed.provider {
        MediaProvider::YouTube => {
            if !cfg.allow_youtube {
                return Err("Заказы с YouTube отключены на этом канале.".into());
            }
            if cfg.block_youtube_shorts && parsed.is_youtube_short {
                return Err("YouTube Shorts запрещены настройками канала.".into());
            }
        }
        MediaProvider::TextSearch => {
            if !cfg.allow_text_search || !cfg.allow_youtube {
                return Err("Поиск по названию трека (YouTube) отключён на этом канале.".into());
            }
        }
        MediaProvider::VkVideo if !cfg.allow_vk_video => {
            return Err("Заказы с VK Video отключены на этом канале.".into());
        }
        MediaProvider::Rutube if !cfg.allow_rutube => {
            return Err("Заказы с Rutube отключены на этом канале.".into());
        }
        MediaProvider::SoundCloud if !cfg.allow_soundcloud => {
            return Err("Заказы с SoundCloud отключены на этом канале.".into());
        }
        _ => {}
    }
    Ok(())
}

/// Validate resolved track metadata against duration, view-count, age-limit, and stop-word rules.
/// Matched stop-words are intentionally never echoed back in error messages.
pub fn check_content_policy(
    resolved: &ResolvedTrack,
    cfg: &crate::config::TwitchConfig,
) -> Result<(), String> {
    if cfg.min_track_seconds > 0
        && let Some(dur) = resolved.duration_seconds
        && dur < cfg.min_track_seconds
    {
        return Err(format!(
            "Трек слишком короткий ({dur} с, минимум {} с).",
            cfg.min_track_seconds
        ));
    }

    if cfg.max_track_seconds > 0
        && let Some(dur) = resolved.duration_seconds
        && dur > cfg.max_track_seconds
    {
        return Err(format!(
            "Трек слишком длинный ({} мин, лимит {} мин).",
            dur / 60,
            cfg.max_track_seconds / 60
        ));
    }

    if cfg.block_age_restricted && resolved.age_limit.is_some_and(|age| age >= 18) {
        return Err("Треки с ограничением 18+ запрещены настройками канала.".into());
    }

    if cfg.min_youtube_views > 0
        && matches!(
            resolved.provider,
            MediaProvider::YouTube | MediaProvider::TextSearch
        )
        && let Some(views) = resolved.view_count
        && views < cfg.min_youtube_views
    {
        return Err(format!(
            "Слишком мало просмотров на YouTube ({views}, минимум {}).",
            cfg.min_youtube_views
        ));
    }

    if !cfg.stop_words.is_empty() {
        let title_lower = resolved.title.to_lowercase();
        let uploader_lower = resolved
            .uploader
            .as_deref()
            .unwrap_or("")
            .to_lowercase();
        let hit = cfg.stop_words.iter().any(|raw| {
            let needle = raw.trim().to_lowercase();
            !needle.is_empty() && (title_lower.contains(&needle) || uploader_lower.contains(&needle))
        });
        if hit {
            return Err("Трек отклонён фильтром стоп-слов канала.".into());
        }
    }

    Ok(())
}

#[derive(Debug, Clone)]
pub struct ResolveOptions<'a> {
    pub yt_dlp_path: &'a str,
    pub bin_dir: &'a Path,
    pub proxy_url: Option<&'a str>,
    pub force_ipv4: bool,
    pub cookies_browser: Option<&'a str>,
    pub cookies_file: Option<&'a str>,
    pub timeout_secs: u64,
}

async fn run_ytdlp_json(
    req: &ParsedRequest,
    opts: &ResolveOptions<'_>,
    use_cookies: bool,
    extractor_args: Option<&str>,
) -> Result<std::process::Output, String> {
    let mut cmd = Command::new(opts.yt_dlp_path);
    cmd.args(["--no-warnings", "--no-playlist", "-J"]);

    if opts.force_ipv4 {
        cmd.arg("-4");
    }
    if req.provider.requires_proxy()
        && let Some(proxy) = opts.proxy_url
        && !proxy.trim().is_empty()
    {
        cmd.args(["--proxy", proxy.trim()]);
    } else {
        // Explicitly disable proxy so stale OS ALL_PROXY / HTTPS_PROXY env vars never cause Connection refused
        cmd.args(["--proxy", ""]);
    }
    if use_cookies {
        apply_cookie_args(&mut cmd, opts.cookies_file, opts.cookies_browser);
    }
    if let Some(ext_args) = extractor_args {
        cmd.args(["--extractor-args", ext_args]);
    }

    cmd.args(["--", &req.target])
        .env("PATH", prepend_bin_to_path(opts.bin_dir))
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
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    tokio::time::timeout(Duration::from_secs(opts.timeout_secs.max(10)), cmd.output())
        .await
        .map_err(|_| "Таймаут получения данных трека (проверьте прокси / YouTube).".to_string())?
        .map_err(|e| format!("Не удалось запустить yt-dlp ({}): {e}", opts.yt_dlp_path))
}

/// Resolve metadata for a parsed request via `yt-dlp -J`, with one automatic fallback retry on
/// YouTube bot-check (without cookies) or browser cookie-database errors (e.g. Windows DPAPI lock).
pub async fn resolve_track(
    req: &ParsedRequest,
    opts: &ResolveOptions<'_>,
) -> Result<ResolvedTrack, String> {
    let mut output = run_ytdlp_json(req, opts, true, None).await?;

    if !output.status.success() && req.provider.requires_proxy() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let has_cookies = opts.cookies_file.is_some_and(|s| !s.trim().is_empty())
            || opts.cookies_browser.is_some_and(|s| !s.trim().is_empty());

        if is_cookie_db_error(&stderr) {
            warn!("yt-dlp: ошибка чтения cookies браузера — повторяю без cookies с fallback player_client");
            output = run_ytdlp_json(req, opts, false, Some(YT_BOT_FALLBACK_CLIENT_ARGS)).await?;
        } else if is_youtube_bot_error(&stderr) && !has_cookies {
            warn!("yt-dlp: YouTube bot-check без cookies — повторяю с fallback player_client");
            output = run_ytdlp_json(req, opts, false, Some(YT_BOT_FALLBACK_CLIENT_ARGS)).await?;
        }
    }

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        warn!("yt-dlp resolve_track ошибка для '{}': {}", req.target, stderr.trim());
        return Err(format!("Трек недоступен: {}", format_ytdlp_error(&stderr)));
    }

    let mut info: Value = serde_json::from_slice(&output.stdout)
        .map_err(|_| "yt-dlp вернул некорректный JSON.".to_string())?;

    if let Some(first) = info
        .get("entries")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .cloned()
    {
        info = first;
    }

    if info.get("is_live").and_then(Value::as_bool) == Some(true) {
        return Err("Прямые трансляции заказывать нельзя.".into());
    }

    let title = info
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("Заказанный трек")
        .to_string();
    let url = info
        .get("webpage_url")
        .and_then(Value::as_str)
        .unwrap_or(&req.target)
        .to_string();
    let duration_seconds = info
        .get("duration")
        .and_then(|v| v.as_u64().or_else(|| v.as_f64().map(|f| f as u64)));
    let uploader = info
        .get("uploader")
        .or_else(|| info.get("channel"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let view_count = info
        .get("view_count")
        .and_then(|v| v.as_u64().or_else(|| v.as_f64().map(|f| f as u64)));
    let age_limit = info
        .get("age_limit")
        .and_then(|v| v.as_u64().or_else(|| v.as_f64().map(|f| f as u64)));

    Ok(ResolvedTrack {
        title,
        url,
        duration_seconds,
        provider: req.provider,
        uploader,
        view_count,
        age_limit,
    })
}

#[derive(Debug, Clone)]
pub struct ResolvedClipStream {
    pub stream_url: String,
    pub headers: HashMap<String, String>,
    pub content_type: String,
}

#[derive(Debug, Clone)]
pub struct DownloadedClipFile {
    pub path: PathBuf,
    pub content_type: String,
}

/// Strictly require both video AND audio tracks (`vcodec!=none` and `acodec!=none`) on every
/// fallback branch so OBS `<video>` never silently receives an audio-only stream (black screen).
const CLIP_FORMAT_SELECTOR: &str = "best[height<=720][vcodec!=none][acodec!=none][ext=mp4][protocol^=http][protocol!=http_dash_segments]/best[height<=720][vcodec!=none][acodec!=none][ext=webm][protocol^=http][protocol!=http_dash_segments]/best[vcodec!=none][acodec!=none][ext=mp4][protocol^=http][protocol!=http_dash_segments]/best[vcodec!=none][acodec!=none][ext=webm][protocol^=http][protocol!=http_dash_segments]";

const CLIP_DOWNLOAD_WITH_FFMPEG: &str = "bestvideo[height<=720][vcodec^=avc1]+bestaudio[acodec^=mp4a]/bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/best[height<=720][vcodec!=none][acodec!=none][ext=mp4]/bestvideo[height<=720]+bestaudio/best[height<=720][vcodec!=none][acodec!=none]/best[vcodec!=none][acodec!=none]";
const CLIP_DOWNLOAD_NO_FFMPEG: &str = "best[height<=720][vcodec!=none][acodec!=none][ext=mp4]/best[height<=720][vcodec!=none][acodec!=none][ext=webm]/best[vcodec!=none][acodec!=none][ext=mp4]/best[vcodec!=none][acodec!=none][ext=webm]";

pub fn clip_cache_dir() -> PathBuf {
    std::env::temp_dir().join("tmsbot-clips")
}

/// Best-effort cleanup of leftover temporary clip files from previous runs.
pub fn cleanup_stale_clip_files() {
    let dir = clip_cache_dir();
    if let Ok(entries) = std::fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_file() {
                let _ = std::fs::remove_file(p);
            }
        }
    }
}

fn cleanup_stem_files(dir: &Path, stem: &str) {
    let prefix = format!("{stem}.");
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(&prefix) {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
}

async fn run_ytdlp_clip_stream(
    url: &str,
    requires_proxy: bool,
    opts: &ResolveOptions<'_>,
    use_cookies: bool,
    extractor_args: Option<&str>,
) -> Result<std::process::Output, String> {
    let mut cmd = Command::new(opts.yt_dlp_path);
    cmd.args([
        "--no-warnings",
        "--no-playlist",
        "-j",
        "-f",
        CLIP_FORMAT_SELECTOR,
    ]);

    if opts.force_ipv4 {
        cmd.arg("-4");
    }
    if requires_proxy
        && let Some(proxy) = opts.proxy_url
        && !proxy.trim().is_empty()
    {
        cmd.args(["--proxy", proxy.trim()]);
    } else {
        cmd.args(["--proxy", ""]);
    }
    if use_cookies {
        apply_cookie_args(&mut cmd, opts.cookies_file, opts.cookies_browser);
    }
    if let Some(ext_args) = extractor_args {
        cmd.args(["--extractor-args", ext_args]);
    }

    cmd.args(["--", url])
        .env("PATH", prepend_bin_to_path(opts.bin_dir))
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
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    tokio::time::timeout(Duration::from_secs(opts.timeout_secs.max(10)), cmd.output())
        .await
        .map_err(|_| "Таймаут получения видеопотока клипа".to_string())?
        .map_err(|e| format!("Не удалось запустить yt-dlp для клипа: {e}"))
}

#[allow(clippy::too_many_arguments)]
async fn run_ytdlp_download_clip(
    url: &str,
    requires_proxy: bool,
    ffmpeg_path: Option<&str>,
    opts: &ResolveOptions<'_>,
    dir: &Path,
    stem: &str,
    use_cookies: bool,
    extractor_args: Option<&str>,
) -> Result<std::process::Output, String> {
    let mut cmd = Command::new(opts.yt_dlp_path);
    let template = dir.join(format!("{stem}.%(ext)s"));
    let format_sel = if ffmpeg_path.is_some() {
        CLIP_DOWNLOAD_WITH_FFMPEG
    } else {
        CLIP_DOWNLOAD_NO_FFMPEG
    };

    cmd.args([
        "--no-warnings",
        "--no-playlist",
        "--no-part",
        "--max-filesize",
        "120M",
        "-f",
        format_sel,
        "-o",
    ])
    .arg(&template);

    if let Some(ff) = ffmpeg_path {
        cmd.args(["--merge-output-format", "mp4"]);
        let ff_path = Path::new(ff);
        if ff_path.components().count() > 1 {
            let loc = ff_path.parent().unwrap_or(ff_path);
            cmd.arg("--ffmpeg-location").arg(loc);
        }
    }
    if opts.force_ipv4 {
        cmd.arg("-4");
    }
    if requires_proxy
        && let Some(proxy) = opts.proxy_url
        && !proxy.trim().is_empty()
    {
        cmd.args(["--proxy", proxy.trim()]);
    } else {
        cmd.args(["--proxy", ""]);
    }
    if use_cookies {
        apply_cookie_args(&mut cmd, opts.cookies_file, opts.cookies_browser);
    }
    if let Some(ext_args) = extractor_args {
        cmd.args(["--extractor-args", ext_args]);
    }

    cmd.args(["--", url])
        .env("PATH", prepend_bin_to_path(opts.bin_dir))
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
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    tokio::time::timeout(Duration::from_secs(opts.timeout_secs.max(45)), cmd.output())
        .await
        .map_err(|_| "Таймаут загрузки видеоклипа".to_string())?
        .map_err(|e| format!("Не удалось запустить yt-dlp для загрузки клипа: {e}"))
}

/// Download a track as a temporary local MP4/WebM file (720p H.264+AAC when `ffmpeg` is present;
/// handles YouTube adaptive streams and VK Video / Rutube HLS reliably for OBS CEF `<video>`).
pub async fn download_clip_file(
    url: &str,
    requires_proxy: bool,
    ffmpeg_path: Option<&str>,
    opts: &ResolveOptions<'_>,
    stem: &str,
) -> Result<DownloadedClipFile, String> {
    let dir = clip_cache_dir();
    std::fs::create_dir_all(&dir)
        .map_err(|e| format!("Не удалось создать папку для временных клипов: {e}"))?;
    cleanup_stem_files(&dir, stem);

    let mut output = match run_ytdlp_download_clip(
        url,
        requires_proxy,
        ffmpeg_path,
        opts,
        &dir,
        stem,
        true,
        None,
    )
    .await
    {
        Ok(o) => o,
        Err(e) => {
            cleanup_stem_files(&dir, stem);
            return Err(e);
        }
    };

    if !output.status.success() && requires_proxy {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let has_cookies = opts.cookies_file.is_some_and(|s| !s.trim().is_empty())
            || opts.cookies_browser.is_some_and(|s| !s.trim().is_empty());

        if is_cookie_db_error(&stderr) {
            warn!("yt-dlp clip download: ошибка cookies — повторяю без cookies с fallback player_client");
            cleanup_stem_files(&dir, stem);
            output = run_ytdlp_download_clip(
                url,
                requires_proxy,
                ffmpeg_path,
                opts,
                &dir,
                stem,
                false,
                Some(YT_BOT_FALLBACK_CLIENT_ARGS),
            )
            .await?;
        } else if is_youtube_bot_error(&stderr) && !has_cookies {
            warn!("yt-dlp clip download: bot-check без cookies — повторяю с fallback player_client");
            cleanup_stem_files(&dir, stem);
            output = run_ytdlp_download_clip(
                url,
                requires_proxy,
                ffmpeg_path,
                opts,
                &dir,
                stem,
                false,
                Some(YT_BOT_FALLBACK_CLIENT_ARGS),
            )
            .await?;
        }
    }

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        warn!("yt-dlp download_clip_file ошибка для '{url}': {}", stderr.trim());
        cleanup_stem_files(&dir, stem);
        return Err(format!("Загрузка клипа не удалась: {}", format_ytdlp_error(&stderr)));
    }

    let prefix = format!("{stem}.");
    let found = std::fs::read_dir(&dir)
        .ok()
        .and_then(|rd| {
            rd.flatten().find_map(|entry| {
                let name = entry.file_name().to_string_lossy().into_owned();
                if !name.starts_with(&prefix)
                    || name.ends_with(".part")
                    || name.ends_with(".ytdl")
                {
                    return None;
                }
                let path = entry.path();
                let meta = std::fs::metadata(&path).ok()?;
                (meta.is_file() && meta.len() > 0).then_some(path)
            })
        });

    let Some(path) = found else {
        cleanup_stem_files(&dir, stem);
        return Err("Файл клипа не создан (возможно превышен лимит 120 МБ).".to_string());
    };

    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("mp4");
    Ok(DownloadedClipFile {
        content_type: mime_for_ext(ext).to_string(),
        path,
    })
}

pub fn mime_for_ext(ext: &str) -> &'static str {
    match ext.trim().to_ascii_lowercase().as_str() {
        "mp4" | "m4v" => "video/mp4",
        "webm" => "video/webm",
        "ogv" => "video/ogg",
        "mp3" => "audio/mpeg",
        "m4a" => "audio/mp4",
        "ogg" | "opus" => "audio/ogg",
        _ => "video/mp4",
    }
}

/// Resolve a direct progressive HTTP(S) media stream URL + required HTTP headers for OBS CEF `<video>`.
/// Returns `Err` if only non-progressive (e.g. HLS-only) formats exist, so callers can seamlessly
/// fall back to `mpv`.
pub async fn resolve_clip_stream(
    url: &str,
    requires_proxy: bool,
    opts: &ResolveOptions<'_>,
) -> Result<ResolvedClipStream, String> {
    let mut output = run_ytdlp_clip_stream(url, requires_proxy, opts, true, None).await?;

    if !output.status.success() && requires_proxy {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let has_cookies = opts.cookies_file.is_some_and(|s| !s.trim().is_empty())
            || opts.cookies_browser.is_some_and(|s| !s.trim().is_empty());

        if is_cookie_db_error(&stderr) {
            warn!("yt-dlp resolve_clip_stream: ошибка cookies — повторяю без cookies");
            output = run_ytdlp_clip_stream(
                url,
                requires_proxy,
                opts,
                false,
                Some(YT_BOT_FALLBACK_CLIENT_ARGS),
            )
            .await?;
        } else if is_youtube_bot_error(&stderr) && !has_cookies {
            warn!("yt-dlp resolve_clip_stream: bot-check — повторяю с fallback player_client");
            output = run_ytdlp_clip_stream(
                url,
                requires_proxy,
                opts,
                false,
                Some(YT_BOT_FALLBACK_CLIENT_ARGS),
            )
            .await?;
        }
    }

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        warn!("yt-dlp resolve_clip_stream ошибка для '{url}': {}", stderr.trim());
        return Err(format!("Видеопоток недоступен: {}", format_ytdlp_error(&stderr)));
    }

    let info: Value = serde_json::from_slice(&output.stdout)
        .map_err(|_| "yt-dlp вернул некорректный JSON видеопотока".to_string())?;

    let stream_url = info
        .get("url")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|u| u.starts_with("http://") || u.starts_with("https://"))
        .ok_or_else(|| "Не найден прямой HTTP-поток для клипа".to_string())?
        .to_string();

    let mut headers = HashMap::new();
    if let Some(obj) = info.get("http_headers").and_then(Value::as_object) {
        for (k, v) in obj {
            if let Some(val) = v.as_str() {
                headers.insert(k.clone(), val.to_string());
            }
        }
    }

    let ext = info.get("ext").and_then(Value::as_str).unwrap_or("mp4");
    Ok(ResolvedClipStream {
        stream_url,
        headers,
        content_type: mime_for_ext(ext).to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn youtube_url_variants_normalize_cleanly() {
        for url in [
            "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
            "https://youtube.com/watch?feature=shared&v=dQw4w9WgXcQ&list=PL12345",
            "https://m.youtube.com/watch?v=dQw4w9WgXcQ",
            "https://music.youtube.com/watch?v=dQw4w9WgXcQ",
            "https://youtu.be/dQw4w9WgXcQ?si=abcdef",
            "https://www.youtube.com/shorts/dQw4w9WgXcQ",
            "https://www.youtube.com/embed/dQw4w9WgXcQ",
            "youtu.be/dQw4w9WgXcQ",
        ] {
            let parsed = parse_request_input(url, false).expect(url);
            assert_eq!(parsed.provider, MediaProvider::YouTube);
            assert_eq!(parsed.target, "https://www.youtube.com/watch?v=dQw4w9WgXcQ");
            assert!(parsed.provider.requires_proxy());
        }
    }

    #[test]
    fn ru_direct_sources_do_not_require_proxy() {
        let vk = parse_request_input("https://vkvideo.ru/video-12345_67890", false).unwrap();
        assert_eq!(vk.provider, MediaProvider::VkVideo);
        assert!(!vk.provider.requires_proxy());

        let rt = parse_request_input("https://rutube.ru/video/abc123def/", false).unwrap();
        assert_eq!(rt.provider, MediaProvider::Rutube);
        assert!(!rt.provider.requires_proxy());

        let sc = parse_request_input("https://soundcloud.com/artist/track", false).unwrap();
        assert_eq!(sc.provider, MediaProvider::SoundCloud);
        assert!(sc.provider.requires_proxy());
    }

    #[test]
    fn text_search_respects_toggle() {
        assert!(parse_request_input("Кино - Группа крови", false).is_err());
        let parsed = parse_request_input("Кино - Группа крови", true).unwrap();
        assert_eq!(parsed.provider, MediaProvider::TextSearch);
        assert_eq!(parsed.target, "ytsearch1:Кино - Группа крови");
    }

    #[test]
    fn rejects_unsupported_domains() {
        assert!(parse_request_input("https://google.com/watch?v=dQw4w9WgXcQ", true).is_err());
        assert!(parse_request_input("", true).is_err());
    }

    #[test]
    fn strips_tracking_query_params_and_fragments_preserving_functional_ones() {
        let sc = parse_request_input(
            "https://soundcloud.com/artist/track?si=abc&utm_source=tg#t=10",
            false,
        )
        .unwrap();
        assert_eq!(sc.target, "https://soundcloud.com/artist/track");

        let vk = parse_request_input(
            "https://vkvideo.ru/video-1_2?t=30&utm_medium=share&fbclid=xyz#frag",
            false,
        )
        .unwrap();
        assert_eq!(vk.target, "https://vkvideo.ru/video-1_2?t=30");
    }

    #[test]
    fn source_policy_blocks_disabled_platforms_and_shorts() {
        let short = parse_request_input("https://www.youtube.com/shorts/dQw4w9WgXcQ", false).unwrap();
        assert!(short.is_youtube_short);
        let normal = parse_request_input("https://youtu.be/dQw4w9WgXcQ", false).unwrap();
        assert!(!normal.is_youtube_short);
        let vk = parse_request_input("https://vkvideo.ru/video-1_2", false).unwrap();
        let sc = parse_request_input("https://soundcloud.com/a/b", false).unwrap();

        let mut cfg = crate::config::TwitchConfig::default();
        assert!(check_source_policy(&short, &cfg).is_ok());

        cfg.block_youtube_shorts = true;
        assert!(check_source_policy(&short, &cfg).is_err());
        assert!(check_source_policy(&normal, &cfg).is_ok());

        cfg.allow_youtube = false;
        assert!(check_source_policy(&normal, &cfg).is_err());
        assert!(check_source_policy(&vk, &cfg).is_ok());

        cfg.allow_vk_video = false;
        assert!(check_source_policy(&vk, &cfg).is_err());

        cfg.allow_soundcloud = false;
        assert!(check_source_policy(&sc, &cfg).is_err());
    }

    #[test]
    fn content_policy_checks_duration_views_age_and_stopwords() {
        let cfg = crate::config::TwitchConfig {
            min_track_seconds: 30,
            max_track_seconds: 300,
            min_youtube_views: 1000,
            block_age_restricted: true,
            stop_words: vec!["earrape".into(), "запрещено".into()],
            ..Default::default()
        };

        let mut track = ResolvedTrack {
            title: "Кино — Группа крови".into(),
            url: "https://www.youtube.com/watch?v=dQw4w9WgXcQ".into(),
            duration_seconds: Some(200),
            provider: MediaProvider::YouTube,
            uploader: Some("Kino Official".into()),
            view_count: Some(50_000),
            age_limit: Some(0),
        };
        assert!(check_content_policy(&track, &cfg).is_ok());

        // Too short
        track.duration_seconds = Some(10);
        assert!(check_content_policy(&track, &cfg).is_err());
        // Too long
        track.duration_seconds = Some(400);
        assert!(check_content_policy(&track, &cfg).is_err());
        track.duration_seconds = Some(200);

        // Age limit
        track.age_limit = Some(18);
        assert!(check_content_policy(&track, &cfg).is_err());
        track.age_limit = Some(0);

        // Low YouTube views rejected, VK Video unaffected
        track.view_count = Some(50);
        assert!(check_content_policy(&track, &cfg).is_err());
        track.provider = MediaProvider::VkVideo;
        assert!(check_content_policy(&track, &cfg).is_ok());
        track.provider = MediaProvider::YouTube;
        track.view_count = Some(50_000);

        // Stop-word in title (case-insensitive) — must NOT echo matched word
        track.title = "Track EARRAPE mix".into();
        let err = check_content_policy(&track, &cfg).unwrap_err();
        assert!(!err.to_lowercase().contains("earrape"));

        // Stop-word in uploader (Cyrillic case-insensitive)
        track.title = "Normal song".into();
        track.uploader = Some("Канал ЗАПРЕЩЕНО".into());
        let err2 = check_content_policy(&track, &cfg).unwrap_err();
        assert!(!err2.to_lowercase().contains("запрещено"));
    }

    #[test]
    fn ytdlp_error_classifiers_and_russian_formatting_hide_raw_urls() {
        let bot_err = "ERROR: [youtube] lC-0j-5GdjU: Sign in to confirm youre not a bot. This helps protect our community. See https://github.com/yt-dlp/yt-dlp/wiki/FAQ";
        assert!(is_youtube_bot_error(bot_err));
        let formatted_bot = format_ytdlp_error(bot_err);
        assert!(formatted_bot.contains("бота"));
        assert!(!formatted_bot.contains("github.com"));

        let dpapi_err = "ERROR: Failed to decrypt with DPAPI. See https://github.com/yt-dlp/yt-dlp/issues/1";
        assert!(is_cookie_db_error(dpapi_err));
        let formatted_dpapi = format_ytdlp_error(dpapi_err);
        assert!(formatted_dpapi.contains("cookies.txt"));
        assert!(!formatted_dpapi.contains("github.com"));

        let priv_err = "ERROR: [youtube] abc: Private video";
        assert!(format_ytdlp_error(priv_err).contains("недоступно"));

        let age_err = "ERROR: Sign in to confirm your age. This video may be inappropriate";
        assert!(format_ytdlp_error(age_err).contains("18+"));

        // Every branch of CLIP_FORMAT_SELECTOR must require BOTH video and audio
        for branch in CLIP_FORMAT_SELECTOR.split('/') {
            assert!(branch.contains("vcodec!=none"), "missing vcodec!=none in {branch}");
            assert!(branch.contains("acodec!=none"), "missing acodec!=none in {branch}");
        }
    }
}
