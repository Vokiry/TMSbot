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
}
