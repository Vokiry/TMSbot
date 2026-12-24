//! RU-resilient network transport layer:
//! 1. Local proxy auto-detection (Hiddify / v2rayN / Nekoray / Clash / ByeDPI)
//! 2. Pure-userspace TLS ClientHello split SOCKS5 proxy (`tls_split`)
//! 3. One-click YouTube diagnostic probe (`probe`)
//! 4. Split-routing domain rules (only YouTube / SoundCloud use proxy; games, OBS, Twitch, VK, Rutube stay direct)

pub mod probe;
pub mod tls_split;

use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpStream;
use url::Url;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetectedProxy {
    pub url: String,
    pub label: String,
}

/// Common loopback proxy ports used by Hiddify, v2rayN, Nekoray, Amnezia, Clash, and ByeDPI.
const COMMON_LOCAL_PROXIES: &[(u16, &str, &str)] = &[
    (10808, "socks5h", "v2rayN / Hiddify (SOCKS5)"),
    (10809, "http", "v2rayN / Hiddify (HTTP)"),
    (2080, "socks5h", "Nekoray / Nekobox (SOCKS5)"),
    (2081, "http", "Nekoray / Nekobox (HTTP)"),
    (12334, "socks5h", "Hiddify Mixed"),
    (7890, "http", "Clash / Mihomo"),
    (1080, "socks5h", "Локальный SOCKS5 / ByeDPI"),
];

/// Probe common localhost proxy ports concurrently with a tight timeout.
pub async fn detect_local_proxies() -> Vec<DetectedProxy> {
    let mut handles = Vec::with_capacity(COMMON_LOCAL_PROXIES.len());
    for &(port, scheme, label) in COMMON_LOCAL_PROXIES {
        handles.push(tokio::spawn(async move {
            let addr: SocketAddr = ([127, 0, 0, 1], port).into();
            let connected =
                tokio::time::timeout(Duration::from_millis(200), TcpStream::connect(addr))
                    .await
                    .is_ok_and(|r| r.is_ok());
            if connected {
                Some(DetectedProxy {
                    url: format!("{scheme}://127.0.0.1:{port}"),
                    label: label.to_string(),
                })
            } else {
                None
            }
        }));
    }

    let mut found = Vec::new();
    for handle in handles {
        if let Ok(Some(proxy)) = handle.await {
            found.push(proxy);
        }
    }
    found
}

/// Check whether a configured proxy URL (`http://...`, `socks5h://...`, etc.) is actually
/// accepting TCP connections right now (tight 300ms timeout).
pub async fn is_proxy_reachable(proxy_url: &str) -> bool {
    let trimmed = proxy_url.trim();
    if trimmed.is_empty() {
        return false;
    }
    let parsed = Url::parse(trimmed)
        .or_else(|_| Url::parse(&format!("http://{trimmed}")))
        .ok();
    let Some(url) = parsed else {
        return false;
    };
    let Some(host) = url.host_str() else {
        return false;
    };
    let Some(port) = url.port_or_known_default() else {
        return false;
    };

    tokio::time::timeout(Duration::from_millis(300), TcpStream::connect((host, port)))
        .await
        .is_ok_and(|r| r.is_ok())
}

/// Determine whether a target host should use split-routing proxy in Russia.
#[allow(dead_code)]
pub fn requires_split_proxy(host: &str) -> bool {
    let h = host.to_ascii_lowercase();
    const PROXIED_SUFFIXES: &[&str] = &[
        "youtube.com",
        "youtu.be",
        "googlevideo.com",
        "ytimg.com",
        "soundcloud.com",
        "sndcdn.com",
    ];
    PROXIED_SUFFIXES
        .iter()
        .any(|suffix| h == *suffix || h.ends_with(&format!(".{suffix}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_proxy_domain_routing() {
        assert!(requires_split_proxy("www.youtube.com"));
        assert!(requires_split_proxy("youtu.be"));
        assert!(requires_split_proxy("music.youtube.com"));
        assert!(requires_split_proxy("soundcloud.com"));

        // RU-native & Twitch stay direct!
        assert!(!requires_split_proxy("vkvideo.ru"));
        assert!(!requires_split_proxy("vk.com"));
        assert!(!requires_split_proxy("rutube.ru"));
        assert!(!requires_split_proxy("api.twitch.tv"));
        assert!(!requires_split_proxy("eventsub.wss.twitch.tv"));
    }

    #[tokio::test]
    async fn proxy_reachability_detects_live_and_closed_ports() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        assert!(is_proxy_reachable(&format!("socks5h://{addr}")).await);
        drop(listener);

        assert!(!is_proxy_reachable(&format!("socks5h://{addr}")).await);
        assert!(!is_proxy_reachable("").await);
        assert!(!is_proxy_reachable("not a valid url").await);
    }
}
