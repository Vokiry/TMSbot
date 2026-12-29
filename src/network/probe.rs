//! One-click YouTube connectivity diagnostic probing Direct -> Userspace TLS-Split -> Local Proxy.

use crate::config::YoutubeTransportMode;
use crate::network::detect_local_proxies;
use crate::network::tls_split::TlsSplitProxy;
use std::time::{Duration, Instant};

const PROBE_URL: &str = "https://www.youtube.com/generate_204";

#[derive(Debug, Clone)]
pub struct ProbeStepResult {
    pub label: String,
    pub ok: bool,
    pub detail: String,
}

#[derive(Debug, Clone)]
pub struct DiagnosticReport {
    pub recommended_mode: YoutubeTransportMode,
    pub recommended_proxy_url: Option<String>,
    pub summary: String,
}

async fn probe_url(proxy_url: Option<&str>, timeout: Duration) -> Result<u128, String> {
    let mut builder = reqwest::Client::builder()
        .connect_timeout(timeout)
        .timeout(timeout)
        .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36");

    if let Some(p) = proxy_url {
        let proxy = reqwest::Proxy::all(p).map_err(|e| format!("неверный прокси: {e}"))?;
        builder = builder.proxy(proxy);
    } else {
        builder = builder.no_proxy();
    }

    let client = builder
        .build()
        .map_err(|e| format!("ошибка HTTP-клиента: {e}"))?;

    let started = Instant::now();
    let resp = client.get(PROBE_URL).send().await.map_err(|e| {
        if e.is_timeout() {
            "таймаут / DPI".to_string()
        } else if e.is_connect() {
            "сброс соединения (DPI)".to_string()
        } else {
            format!("ошибка: {e}")
        }
    })?;

    let status = resp.status();
    if status.is_success() || status.as_u16() == 204 {
        Ok(started.elapsed().as_millis())
    } else {
        Err(format!("HTTP {}", status.as_u16()))
    }
}

/// Run the full 3-tier YouTube diagnostic chain and recommend the best transport mode.
pub async fn run_youtube_diagnostic(configured_proxy: &str, force_ipv4: bool) -> DiagnosticReport {
    let mut steps = Vec::new();

    // 1. Direct connection
    let direct_res = probe_url(None, Duration::from_secs(4)).await;
    let direct_ok = direct_res.is_ok();
    steps.push(match direct_res {
        Ok(ms) => ProbeStepResult {
            label: "Прямое".into(),
            ok: true,
            detail: format!("ОК ({ms} мс)"),
        },
        Err(err) => ProbeStepResult {
            label: "Прямое".into(),
            ok: false,
            detail: err,
        },
    });

    // 2. Built-in Userspace TLS-Split SOCKS5 proxy
    let split_step = match TlsSplitProxy::start(0, force_ipv4).await {
        Ok(proxy) => {
            let url = proxy.socks5h_url();
            let res = probe_url(Some(&url), Duration::from_secs(5)).await;
            proxy.stop();
            match res {
                Ok(ms) => ProbeStepResult {
                    label: "TLS-Split".into(),
                    ok: true,
                    detail: format!("ОК ({ms} мс)"),
                },
                Err(err) => ProbeStepResult {
                    label: "TLS-Split".into(),
                    ok: false,
                    detail: err,
                },
            }
        }
        Err(err) => ProbeStepResult {
            label: "TLS-Split".into(),
            ok: false,
            detail: format!("не удалось запустить: {err}"),
        },
    };
    let split_ok = split_step.ok;
    steps.push(split_step);

    // 3. Configured or auto-detected local proxy
    let mut proxy_to_test = configured_proxy.trim().to_string();
    if proxy_to_test.is_empty()
        && let Some(first) = detect_local_proxies().await.into_iter().next()
    {
        proxy_to_test = first.url;
    }

    let mut local_proxy_ok = false;
    let mut working_proxy_url = None;
    if !proxy_to_test.is_empty() {
        match probe_url(Some(&proxy_to_test), Duration::from_secs(5)).await {
            Ok(ms) => {
                local_proxy_ok = true;
                working_proxy_url = Some(proxy_to_test.clone());
                steps.push(ProbeStepResult {
                    label: format!("Прокси ({proxy_to_test})"),
                    ok: true,
                    detail: format!("ОК ({ms} мс)"),
                });
            }
            Err(err) => {
                steps.push(ProbeStepResult {
                    label: format!("Прокси ({proxy_to_test})"),
                    ok: false,
                    detail: err,
                });
            }
        }
    }

    let (recommended_mode, verdict) = if direct_ok {
        (
            YoutubeTransportMode::DirectOnly,
            "YouTube доступен напрямую — прокси не требуется",
        )
    } else if split_ok {
        (
            YoutubeTransportMode::UserspaceTlsSplit,
            "Встроенный Userspace TLS-Split обошёл DPI — сторонний прокси не нужен",
        )
    } else if local_proxy_ok {
        (
            YoutubeTransportMode::LocalProxy,
            "ТСПУ блокирует прямой доступ и сплит — выбран рабочий локальный прокси",
        )
    } else {
        (
            YoutubeTransportMode::LocalProxy,
            "YouTube недоступен напрямую и через TLS-Split. Запустите Hiddify / v2rayN / Nekoray или используйте VK Video / Rutube",
        )
    };

    let line = steps
        .iter()
        .map(|s| {
            let status = if s.ok { "OK" } else { "нет" };
            format!("{}: {} ({})", s.label, status, s.detail)
        })
        .collect::<Vec<_>>()
        .join(" · ");

    DiagnosticReport {
        recommended_mode,
        recommended_proxy_url: working_proxy_url,
        summary: format!("{line}\n{verdict}"),
    }
}
