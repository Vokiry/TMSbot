//! Minimal, zero-bloat OBS WebSocket v5 client subscribing to `InputVolumeMeters`.

use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, info, warn};

/// Bitmask: General (1<<0) | Inputs (1<<3) | InputVolumeMeters (1<<16).
const EVENT_SUBSCRIPTIONS: u64 = (1 << 0) | (1 << 3) | (1 << 16);

#[derive(Debug, Clone)]
pub enum ObsEvent {
    Connected { inputs: Vec<String> },
    Disconnected { reason: String },
    /// Peak audio level (in dB, -60.0..=0.0) for a specific OBS input source.
    VolumeLevel { source_name: String, peak_db: f32 },
}

/// Compute OBS WebSocket v5 authentication response:
/// `base64(sha256(base64(sha256(password + salt)) + challenge))`
pub fn compute_obs_auth(password: &str, salt: &str, challenge: &str) -> String {
    let b64 = base64::engine::general_purpose::STANDARD;
    let secret_hash = Sha256::digest(format!("{password}{salt}").as_bytes());
    let secret_b64 = b64.encode(secret_hash);
    let auth_hash = Sha256::digest(format!("{secret_b64}{challenge}").as_bytes());
    b64.encode(auth_hash)
}

/// Convert linear amplitude multiplier (from `inputLevelsMul`) to decibels, floored at -60 dB.
pub fn mul_to_db(mul: f64) -> f32 {
    if !mul.is_finite() || mul <= 0.001 {
        return -60.0;
    }
    (20.0 * mul.log10() as f32).clamp(-60.0, 0.0)
}

/// Extract the highest peak multiplier across all channels of an `InputVolumeMeters` entry.
pub fn extract_peak_db(levels_mul: &Value) -> f32 {
    let mut max_mul = 0.0_f64;
    if let Some(channels) = levels_mul.as_array() {
        for ch in channels {
            if let Some(vals) = ch.as_array() {
                for v in vals {
                    if let Some(m) = v.as_f64()
                        && m > max_mul
                    {
                        max_mul = m;
                    }
                }
            }
        }
    }
    mul_to_db(max_mul)
}

/// Connect to OBS WebSocket v5 and stream `ObsEvent` updates until stopped or disconnected.
pub async fn run_obs_session(
    host: String,
    port: u16,
    password: String,
    tx: mpsc::UnboundedSender<ObsEvent>,
    mut stop_rx: tokio::sync::oneshot::Receiver<()>,
) {
    let url = format!("ws://{host}:{port}");
    info!("Подключение к OBS WebSocket: {url}");

    let (mut ws, _) = match connect_async(&url).await {
        Ok(pair) => pair,
        Err(err) => {
            let _ = tx.send(ObsEvent::Disconnected {
                reason: format!("Не удалось подключиться ({err})"),
            });
            return;
        }
    };

    // 1. Expect Hello (op: 0)
    let hello_msg = match ws.next().await {
        Some(Ok(Message::Text(txt))) => txt,
        other => {
            let _ = tx.send(ObsEvent::Disconnected {
                reason: format!("Неожиданный ответ OBS Hello: {other:?}"),
            });
            return;
        }
    };

    let hello: Value = match serde_json::from_str(&hello_msg) {
        Ok(v) => v,
        Err(err) => {
            let _ = tx.send(ObsEvent::Disconnected {
                reason: format!("Ошибка разбора Hello JSON: {err}"),
            });
            return;
        }
    };

    let mut identify_d = json!({
        "rpcVersion": 1,
        "eventSubscriptions": EVENT_SUBSCRIPTIONS,
    });

    if let Some(auth) = hello.pointer("/d/authentication") {
        let salt = auth.get("salt").and_then(Value::as_str).unwrap_or("");
        let challenge = auth.get("challenge").and_then(Value::as_str).unwrap_or("");
        if !salt.is_empty() && !challenge.is_empty() {
            let auth_str = compute_obs_auth(&password, salt, challenge);
            identify_d["authentication"] = Value::String(auth_str);
        }
    }

    let identify = json!({ "op": 1, "d": identify_d });
    if let Err(err) = ws.send(Message::Text(identify.to_string().into())).await {
        let _ = tx.send(ObsEvent::Disconnected {
            reason: format!("Ошибка отправки Identify: {err}"),
        });
        return;
    }

    // 2. Expect Identified (op: 2)
    match ws.next().await {
        Some(Ok(Message::Text(txt))) => {
            let v: Value = serde_json::from_str(&txt).unwrap_or_default();
            if v.get("op").and_then(Value::as_u64) != Some(2) {
                let _ = tx.send(ObsEvent::Disconnected {
                    reason: "Ошибка авторизации OBS (проверьте пароль)".to_string(),
                });
                return;
            }
        }
        Some(Ok(Message::Close(frame))) => {
            let reason = frame
                .map(|f| f.reason.to_string())
                .filter(|r| !r.is_empty())
                .unwrap_or_else(|| "Неверный пароль OBS WebSocket".to_string());
            let _ = tx.send(ObsEvent::Disconnected { reason });
            return;
        }
        other => {
            let _ = tx.send(ObsEvent::Disconnected {
                reason: format!("OBS разорвал handshake: {other:?}"),
            });
            return;
        }
    }

    // 3. Request input list (op: 6)
    let req = json!({
        "op": 6,
        "d": {
            "requestType": "GetInputList",
            "requestId": "init-inputs"
        }
    });
    let _ = ws.send(Message::Text(req.to_string().into())).await;

    let mut announced_connected = false;

    loop {
        tokio::select! {
            _ = &mut stop_rx => {
                let _ = ws.close(None).await;
                let _ = tx.send(ObsEvent::Disconnected {
                    reason: "Отключено пользователем".to_string(),
                });
                return;
            }
            maybe_msg = ws.next() => {
                let Some(msg_res) = maybe_msg else {
                    let _ = tx.send(ObsEvent::Disconnected {
                        reason: "Соединение с OBS закрыто".to_string(),
                    });
                    return;
                };
                match msg_res {
                    Ok(Message::Text(txt)) => {
                        let Ok(v) = serde_json::from_str::<Value>(&txt) else {
                            continue;
                        };
                        match v.get("op").and_then(Value::as_u64) {
                            Some(7) => {
                                // RequestResponse for GetInputList
                                if v.pointer("/d/requestId").and_then(Value::as_str) == Some("init-inputs") {
                                    let inputs = v
                                        .pointer("/d/responseData/inputs")
                                        .and_then(Value::as_array)
                                        .map(|arr| {
                                            arr.iter()
                                                .filter_map(|item| {
                                                    item.get("inputName")
                                                        .and_then(Value::as_str)
                                                        .map(ToString::to_string)
                                                })
                                                .collect::<Vec<_>>()
                                        })
                                        .unwrap_or_default();
                                    announced_connected = true;
                                    let _ = tx.send(ObsEvent::Connected { inputs });
                                }
                            }
                            Some(5) => {
                                // Event
                                let etype = v.pointer("/d/eventType").and_then(Value::as_str);
                                if etype == Some("InputVolumeMeters") {
                                    if !announced_connected {
                                        announced_connected = true;
                                        let _ = tx.send(ObsEvent::Connected { inputs: Vec::new() });
                                    }
                                    if let Some(inputs) = v.pointer("/d/eventData/inputs").and_then(Value::as_array) {
                                        for input in inputs {
                                            let Some(name) = input.get("inputName").and_then(Value::as_str) else {
                                                continue;
                                            };
                                            let Some(levels) = input.get("inputLevelsMul") else {
                                                continue;
                                            };
                                            let peak_db = extract_peak_db(levels);
                                            let _ = tx.send(ObsEvent::VolumeLevel {
                                                source_name: name.to_string(),
                                                peak_db,
                                            });
                                        }
                                    }
                                } else {
                                    debug!("OBS event: {etype:?}");
                                }
                            }
                            _ => {}
                        }
                    }
                    Ok(Message::Ping(payload)) => {
                        let _ = ws.send(Message::Pong(payload)).await;
                    }
                    Ok(Message::Close(_)) => {
                        let _ = tx.send(ObsEvent::Disconnected {
                            reason: "OBS закрыл соединение".to_string(),
                        });
                        return;
                    }
                    Err(err) => {
                        warn!("OBS WebSocket error: {err}");
                        let _ = tx.send(ObsEvent::Disconnected {
                            reason: format!("Ошибка связи: {err}"),
                        });
                        return;
                    }
                    _ => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn obs_v5_auth_matches_sha256_base64_spec() {
        let auth = compute_obs_auth(
            "supersecretpassword",
            "lM1GncleQOaCu9lT1yeUZhFYnqhsLLP1G5lAGo3ixaI=",
            "+IxH4CnCiqpX1rM9scsNynZzbOe4KhDeagEndOo7vKU=",
        );
        assert_eq!(auth, "Vpz1OuPL+YkOdl5HD+/A6YNjGT16YLQz4RW1xaomyao=");
    }

    #[test]
    fn db_conversion_clamps_properly() {
        assert_eq!(mul_to_db(0.0), -60.0);
        assert_eq!(mul_to_db(1.0), 0.0);
        assert!((mul_to_db(0.1) - (-20.0)).abs() < 0.01);
        assert!((mul_to_db(0.01) - (-40.0)).abs() < 0.01);
    }
}
