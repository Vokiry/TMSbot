//! Lightweight GitHub Releases update checker (non-intrusive, strictly read-only).

use serde_json::Value;
use std::time::Duration;

pub const RELEASES_PAGE_URL: &str = "https://github.com/Vokiry/TMSbot/releases/latest";
pub const RELEASES_API_URL: &str = "https://api.github.com/repos/Vokiry/TMSbot/releases/latest";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateInfo {
    pub latest_version: String,
    pub release_url: String,
}

/// Parse a `major.minor.patch` version string (allowing optional leading `v`/`V` and `-pre`/`+build`).
pub fn parse_semver(raw: &str) -> Option<(u64, u64, u64)> {
    let trimmed = raw.trim();
    let without_v = trimmed
        .strip_prefix('v')
        .or_else(|| trimmed.strip_prefix('V'))
        .unwrap_or(trimmed);
    let core = without_v.split(['-', '+']).next()?;
    let mut parts = core.split('.');
    let major = parts.next()?.parse::<u64>().ok()?;
    let minor = parts.next()?.parse::<u64>().ok()?;
    let patch = parts.next()?.parse::<u64>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

/// Return `true` only when both strings are valid semver triples and `latest > current`.
pub fn is_newer_version(latest: &str, current: &str) -> bool {
    match (parse_semver(latest), parse_semver(current)) {
        (Some(l), Some(c)) => l > c,
        _ => false,
    }
}

/// Query GitHub Releases for a newer version of TMSbot. Returns `None` on any error or when up to date.
pub async fn check_for_updates(current_version: &str, proxy_url: Option<&str>) -> Option<UpdateInfo> {
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .user_agent(format!("tmsbot/{current_version}"));
    if let Some(p) = proxy_url
        && !p.trim().is_empty()
        && let Ok(proxy) = reqwest::Proxy::all(p.trim())
    {
        builder = builder.proxy(proxy);
    } else {
        builder = builder.no_proxy();
    }
    let client = builder.build().ok()?;

    let resp = client.get(RELEASES_API_URL).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let body: Value = resp.json().await.ok()?;
    let tag_name = body.get("tag_name").and_then(Value::as_str)?.trim();
    if !is_newer_version(tag_name, current_version) {
        return None;
    }
    let release_url = body
        .get("html_url")
        .and_then(Value::as_str)
        .filter(|u| u.starts_with("https://github.com/Vokiry/TMSbot/"))
        .unwrap_or(RELEASES_PAGE_URL)
        .to_string();

    Some(UpdateInfo {
        latest_version: tag_name.to_string(),
        release_url,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_compares_semver_tags() {
        assert_eq!(parse_semver("v1.0.4"), Some((1, 0, 4)));
        assert_eq!(parse_semver("1.2.3"), Some((1, 2, 3)));
        assert_eq!(parse_semver("V2.0.0-beta.1+build5"), Some((2, 0, 0)));
        assert_eq!(parse_semver("latest"), None);
        assert_eq!(parse_semver("1.0"), None);

        assert!(is_newer_version("v1.0.5", "1.0.4"));
        assert!(is_newer_version("v1.1.0", "1.0.9"));
        assert!(!is_newer_version("v1.0.4", "1.0.4"));
        assert!(!is_newer_version("v1.0.3", "1.0.4"));
        assert!(!is_newer_version("latest", "1.0.4"));
    }
}
