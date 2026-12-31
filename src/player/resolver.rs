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
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;
use url::Url;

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
}

#[derive(Debug, Clone)]
pub struct ResolvedTrack {
    pub title: String,
    pub url: String,
    pub duration_seconds: Option<u64>,
    pub provider: MediaProvider,
}

/// Extract a valid 11-character YouTube video ID from any common YouTube URL format.
pub fn extract_youtube_video_id(input: &str) -> Option<String> {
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
        return is_valid_yt_id(id).then(|| id.to_string());
    }

    if path == "/watch" || path == "/watch/" {
        for (k, v) in parsed.query_pairs() {
            if k == "v" && is_valid_yt_id(&v) {
                return Some(v.into_owned());
            }
        }
        return None;
    }

    for prefix in ["/shorts/", "/embed/", "/v/"] {
        if let Some(rest) = path.strip_prefix(prefix) {
            let id = rest.split('/').next()?;
            return is_valid_yt_id(id).then(|| id.to_string());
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
    if let Some(vid) = extract_youtube_video_id(trimmed) {
        return Ok(ParsedRequest {
            provider: MediaProvider::YouTube,
            target: format!("https://www.youtube.com/watch?v={vid}"),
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
            });
        }
        if host == "rutube.ru" || host.ends_with(".rutube.ru") {
            strip_tracking_query_params(&mut parsed);
            return Ok(ParsedRequest {
                provider: MediaProvider::Rutube,
                target: parsed.to_string(),
            });
        }
        if host == "soundcloud.com" || host.ends_with(".soundcloud.com") {
            strip_tracking_query_params(&mut parsed);
            return Ok(ParsedRequest {
                provider: MediaProvider::SoundCloud,
                target: parsed.to_string(),
            });
        }
        return Err("Поддерживаются ссылки: YouTube, VK Video, Rutube и SoundCloud.".into());
    }

    // 3. Text search fallback
    if allow_text_search && trimmed.chars().count() >= 3 {
        return Ok(ParsedRequest {
            provider: MediaProvider::TextSearch,
            target: format!("ytsearch1:{trimmed}"),
        });
    }

    Err("Нужна ссылка на YouTube, VK Video, Rutube или SoundCloud.".into())
}

#[derive(Debug, Clone)]
pub struct ResolveOptions<'a> {
    pub yt_dlp_path: &'a str,
    pub bin_dir: &'a Path,
    pub proxy_url: Option<&'a str>,
    pub force_ipv4: bool,
    pub cookies_browser: Option<&'a str>,
    pub timeout_secs: u64,
}

/// Resolve metadata for a parsed request via `yt-dlp -J`.
pub async fn resolve_track(
    req: &ParsedRequest,
    opts: &ResolveOptions<'_>,
) -> Result<ResolvedTrack, String> {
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
    if let Some(browser) = opts.cookies_browser
        && !browser.trim().is_empty()
    {
        cmd.args(["--cookies-from-browser", browser.trim()]);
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

    let output = tokio::time::timeout(Duration::from_secs(opts.timeout_secs.max(10)), cmd.output())
        .await
        .map_err(|_| "Таймаут получения данных трека (проверьте прокси / YouTube).".to_string())?
        .map_err(|e| format!("Не удалось запустить yt-dlp ({}): {e}", opts.yt_dlp_path))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let short = stderr.lines().last().unwrap_or("ошибка yt-dlp");
        return Err(format!("Трек недоступен: {short}"));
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

    Ok(ResolvedTrack {
        title,
        url,
        duration_seconds,
        provider: req.provider,
    })
}

#[derive(Debug, Clone)]
pub struct ResolvedClipStream {
    pub stream_url: String,
    pub headers: HashMap<String, String>,
    pub content_type: String,
}

const CLIP_FORMAT_SELECTOR: &str = "best[height<=720][vcodec!=none][acodec!=none][ext=mp4][protocol^=http][protocol!=http_dash_segments]/best[height<=720][vcodec!=none][acodec!=none][protocol^=http][protocol!=http_dash_segments]/best[vcodec!=none][acodec!=none][protocol^=http][protocol!=http_dash_segments]/best[acodec!=none][protocol^=http][protocol!=http_dash_segments]";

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
    if let Some(browser) = opts.cookies_browser
        && !browser.trim().is_empty()
    {
        cmd.args(["--cookies-from-browser", browser.trim()]);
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

    let output = tokio::time::timeout(Duration::from_secs(opts.timeout_secs.max(10)), cmd.output())
        .await
        .map_err(|_| "Таймаут получения видеопотока клипа".to_string())?
        .map_err(|e| format!("Не удалось запустить yt-dlp для клипа: {e}"))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let short = stderr.lines().last().unwrap_or("нет прогрессивного потока");
        return Err(format!("Видеопоток недоступен: {short}"));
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
}
