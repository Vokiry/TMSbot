//! Twitch EventSub WebSocket client.
//!
//! Spec-compliant implementation:
//! - Uses `keepalive_timeout_seconds=30` and enforces a live keepalive deadline (+15s grace) so
//!   silently half-open TCP connections always recover automatically
//! - Keeps the WebSocket sink alive to answer `Ping` frames with `Pong` and close cleanly
//! - Performs zero-downtime `session_reconnect`: connects to `reconnect_url` and waits for
//!   `session_welcome` BEFORE closing the old socket (falls back to fresh subscribe on error)
//! - Properly parses `msg["payload"]["subscription"]` and `msg["payload"]["event"]`

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::{HashSet, VecDeque};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, info, warn};

pub const EVENTSUB_WS_URL: &str = "wss://eventsub.wss.twitch.tv/ws?keepalive_timeout_seconds=30";
pub const SUB_REDEMPTION: &str = "channel.channel_points_custom_reward_redemption.add";
pub const SUB_CHAT_MESSAGE: &str = "channel.chat.message";

const WELCOME_TIMEOUT: Duration = Duration::from_secs(15);
const KEEPALIVE_GRACE_SECS: u64 = 15;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedemptionEvent {
    pub redemption_id: String,
    pub reward_id: String,
    pub user_id: String,
    pub user_login: String,
    pub user_name: String,
    pub user_input: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatMessageEvent {
    pub user_id: String,
    pub user_login: String,
    pub user_name: String,
    pub text: String,
    pub is_mod_or_broadcaster: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TwitchEvent {
    SessionWelcome {
        session_id: String,
        is_reconnect: bool,
    },
    Redemption(RedemptionEvent),
    ChatMessage(ChatMessageEvent),
    Revoked {
        sub_type: String,
        status: String,
    },
    Disconnected {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ParsedFrame {
    Welcome {
        session_id: String,
        keepalive_secs: u64,
    },
    Reconnect(String),
    Keepalive,
    Event {
        message_id: Option<String>,
        event: TwitchEvent,
    },
    Close,
    Ignore,
}

struct SeenMessageIds {
    ttl: Duration,
    max_entries: usize,
    order: VecDeque<(String, Instant)>,
    set: HashSet<String>,
}

impl SeenMessageIds {
    fn new(ttl: Duration, max_entries: usize) -> Self {
        Self {
            ttl,
            max_entries: max_entries.max(1),
            order: VecDeque::new(),
            set: HashSet::new(),
        }
    }

    fn mark_if_new(&mut self, id: &str, now: Instant) -> bool {
        while let Some((_, ts)) = self.order.front() {
            if now.duration_since(*ts) >= self.ttl {
                if let Some((old, _)) = self.order.pop_front() {
                    self.set.remove(&old);
                }
            } else {
                break;
            }
        }
        if self.set.contains(id) {
            return false;
        }
        while self.order.len() >= self.max_entries {
            if let Some((old, _)) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
        let owned = id.to_string();
        self.set.insert(owned.clone());
        self.order.push_back((owned, now));
        true
    }
}

fn parse_eventsub_frame(raw: &str) -> Option<ParsedFrame> {
    let msg: Value = serde_json::from_str(raw).ok()?;
    let mtype = msg.pointer("/metadata/message_type").and_then(Value::as_str)?;
    let message_id = msg
        .pointer("/metadata/message_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let payload = msg.get("payload")?;

    match mtype {
        "session_welcome" => {
            let sid = payload.pointer("/session/id").and_then(Value::as_str)?;
            let keepalive = payload
                .pointer("/session/keepalive_timeout_seconds")
                .and_then(Value::as_u64)
                .unwrap_or(30)
                .max(10);
            Some(ParsedFrame::Welcome {
                session_id: sid.to_string(),
                keepalive_secs: keepalive,
            })
        }
        "session_keepalive" => Some(ParsedFrame::Keepalive),
        "session_reconnect" => {
            let url = payload
                .pointer("/session/reconnect_url")
                .and_then(Value::as_str)?;
            Some(ParsedFrame::Reconnect(url.to_string()))
        }
        "revocation" => {
            let sub = payload.get("subscription")?;
            let sub_type = sub
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let status = sub
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            Some(ParsedFrame::Event {
                message_id,
                event: TwitchEvent::Revoked { sub_type, status },
            })
        }
        "notification" => {
            let sub_type = payload
                .pointer("/subscription/type")
                .and_then(Value::as_str)?;
            let ev = payload.get("event")?;
            match sub_type {
                SUB_REDEMPTION => Some(ParsedFrame::Event {
                    message_id,
                    event: TwitchEvent::Redemption(RedemptionEvent {
                        redemption_id: str_field(ev, "id"),
                        reward_id: ev
                            .pointer("/reward/id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        user_id: str_field(ev, "user_id"),
                        user_login: str_field(ev, "user_login"),
                        user_name: str_field(ev, "user_name"),
                        user_input: str_field(ev, "user_input"),
                    }),
                }),
                SUB_CHAT_MESSAGE => {
                    let is_mod_or_broadcaster = ev
                        .get("badges")
                        .and_then(Value::as_array)
                        .is_some_and(|badges| {
                            badges.iter().any(|b| {
                                matches!(
                                    b.get("set_id").and_then(Value::as_str),
                                    Some("broadcaster" | "moderator")
                                )
                            })
                        });
                    Some(ParsedFrame::Event {
                        message_id,
                        event: TwitchEvent::ChatMessage(ChatMessageEvent {
                            user_id: str_field(ev, "chatter_user_id"),
                            user_login: str_field(ev, "chatter_user_login"),
                            user_name: str_field(ev, "chatter_user_name"),
                            text: ev
                                .pointer("/message/text")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                            is_mod_or_broadcaster,
                        }),
                    })
                }
                _ => Some(ParsedFrame::Ignore),
            }
        }
        "session_close" | "close" => Some(ParsedFrame::Close),
        _ => Some(ParsedFrame::Ignore),
    }
}

fn str_field(v: &Value, key: &str) -> String {
    v.get(key)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

async fn wait_for_welcome<S>(ws: &mut S) -> Result<(String, u64), String>
where
    S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>>
        + SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error>
        + Unpin,
{
    while let Some(msg_res) = ws.next().await {
        let msg = msg_res.map_err(|e| format!("Ошибка чтения WS до welcome: {e}"))?;
        match msg {
            Message::Text(txt) => {
                if let Some(ParsedFrame::Welcome {
                    session_id,
                    keepalive_secs,
                }) = parse_eventsub_frame(&txt)
                {
                    return Ok((session_id, keepalive_secs));
                }
            }
            Message::Ping(p) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            Message::Close(_) => {
                return Err("Сервер закрыл соединение до session_welcome".to_string());
            }
            _ => {}
        }
    }
    Err("Соединение оборвалось до получения session_welcome".to_string())
}

/// Run the EventSub WebSocket client loop with keepalive monitoring, Ping/Pong replies,
/// zero-downtime `session_reconnect` migration, and automatic backoff until `stop_rx` fires.
pub async fn run_eventsub_loop(
    tx: mpsc::UnboundedSender<TwitchEvent>,
    mut stop_rx: oneshot::Receiver<()>,
) {
    let mut backoff_sec = 2u64;
    let mut seen_ids = SeenMessageIds::new(Duration::from_secs(600), 1024);

    loop {
        info!("Подключение к Twitch EventSub: {EVENTSUB_WS_URL}");
        let mut ws = match tokio::select! {
            _ = &mut stop_rx => {
                let _ = tx.send(TwitchEvent::Disconnected { reason: "Остановлено".into() });
                return;
            }
            res = connect_async(EVENTSUB_WS_URL) => res,
        } {
            Ok((stream, _)) => stream,
            Err(err) => {
                warn!("EventSub ошибка подключения: {err}, повтор через {backoff_sec}с");
                let _ = tx.send(TwitchEvent::Disconnected {
                    reason: format!("Переподключение ({backoff_sec}с)..."),
                });
                tokio::select! {
                    _ = &mut stop_rx => return,
                    _ = tokio::time::sleep(Duration::from_secs(backoff_sec)) => {}
                }
                backoff_sec = (backoff_sec * 2).min(30);
                continue;
            }
        };

        // 1. Wait for `session_welcome` within 15 seconds
        let welcome_res = tokio::select! {
            _ = &mut stop_rx => {
                let _ = ws.close(None).await;
                let _ = tx.send(TwitchEvent::Disconnected { reason: "Остановлено".into() });
                return;
            }
            res = tokio::time::timeout(WELCOME_TIMEOUT, wait_for_welcome(&mut ws)) => res,
        };

        let (session_id, mut keepalive_secs) = match welcome_res {
            Ok(Ok(pair)) => {
                backoff_sec = 2;
                pair
            }
            Ok(Err(err)) => {
                warn!("EventSub не получил welcome: {err}");
                let _ = ws.close(None).await;
                tokio::select! {
                    _ = &mut stop_rx => return,
                    _ = tokio::time::sleep(Duration::from_secs(backoff_sec)) => {}
                }
                backoff_sec = (backoff_sec * 2).min(30);
                continue;
            }
            Err(_) => {
                warn!("EventSub таймаут ожидания session_welcome (15с)");
                let _ = ws.close(None).await;
                tokio::select! {
                    _ = &mut stop_rx => return,
                    _ = tokio::time::sleep(Duration::from_secs(backoff_sec)) => {}
                }
                backoff_sec = (backoff_sec * 2).min(30);
                continue;
            }
        };

        info!("EventSub session_welcome: {session_id} (keepalive={keepalive_secs}с)");
        let _ = tx.send(TwitchEvent::SessionWelcome {
            session_id,
            is_reconnect: false,
        });

        let mut deadline =
            tokio::time::Instant::now() + Duration::from_secs(keepalive_secs + KEEPALIVE_GRACE_SECS);

        // 2. Active frame loop with keepalive deadline + seamless reconnect migration
        loop {
            let next_msg = tokio::select! {
                _ = &mut stop_rx => {
                    let _ = ws.close(None).await;
                    let _ = tx.send(TwitchEvent::Disconnected { reason: "Остановлено".into() });
                    return;
                }
                _ = tokio::time::sleep_until(deadline) => {
                    warn!("EventSub таймаут keepalive ({}с без пакетов) — переподключаюсь", keepalive_secs + KEEPALIVE_GRACE_SECS);
                    let _ = ws.close(None).await;
                    let _ = tx.send(TwitchEvent::Disconnected {
                        reason: "Потеря связи с Twitch (keepalive timeout), переподключаюсь...".into(),
                    });
                    break;
                }
                item = ws.next() => item,
            };

            let Some(msg_res) = next_msg else {
                warn!("EventSub поток закрыт, переподключаюсь...");
                let _ = tx.send(TwitchEvent::Disconnected {
                    reason: "Соединение Twitch закрыто, переподключаюсь...".into(),
                });
                break;
            };

            match msg_res {
                Ok(Message::Text(txt)) => {
                    deadline = tokio::time::Instant::now()
                        + Duration::from_secs(keepalive_secs + KEEPALIVE_GRACE_SECS);
                    match parse_eventsub_frame(&txt) {
                        Some(ParsedFrame::Welcome {
                            session_id: sid,
                            keepalive_secs: k,
                        }) => {
                            keepalive_secs = k;
                            info!("EventSub повторный welcome: {sid}");
                        }
                        Some(ParsedFrame::Reconnect(new_url)) => {
                            // Zero-downtime migration per Twitch spec: connect & welcome on the new
                            // URL BEFORE closing the old socket so zero events are lost in transit.
                            info!("EventSub запросил бесшовную миграцию: {new_url}");
                            match tokio::time::timeout(WELCOME_TIMEOUT, async {
                                let (mut new_ws, _) = connect_async(&new_url)
                                    .await
                                    .map_err(|e| format!("connect: {e}"))?;
                                let (new_sid, new_k) = wait_for_welcome(&mut new_ws).await?;
                                Ok::<_, String>((new_ws, new_sid, new_k))
                            })
                            .await
                            {
                                Ok(Ok((new_ws, new_sid, new_k))) => {
                                    info!(
                                        "EventSub миграция успешна: {new_sid} (keepalive={new_k}с)"
                                    );
                                    let _ = ws.close(None).await;
                                    ws = new_ws;
                                    keepalive_secs = new_k;
                                    deadline = tokio::time::Instant::now()
                                        + Duration::from_secs(keepalive_secs + KEEPALIVE_GRACE_SECS);
                                    let _ = tx.send(TwitchEvent::SessionWelcome {
                                        session_id: new_sid,
                                        is_reconnect: true,
                                    });
                                }
                                Ok(Err(err)) => {
                                    warn!(
                                        "Бесшовная миграция EventSub не удалась ({err}) — переподключаюсь с нуля"
                                    );
                                    let _ = ws.close(None).await;
                                    break;
                                }
                                Err(_) => {
                                    warn!(
                                        "Таймаут бесшовной миграции EventSub — переподключаюсь с нуля"
                                    );
                                    let _ = ws.close(None).await;
                                    break;
                                }
                            }
                        }
                        Some(ParsedFrame::Event { message_id, event }) => {
                            if let Some(ref mid) = message_id
                                && !seen_ids.mark_if_new(mid, Instant::now())
                            {
                                debug!("EventSub пропуск дубликата message_id={mid}");
                                continue;
                            }
                            let _ = tx.send(event);
                        }
                        Some(ParsedFrame::Keepalive) => debug!("EventSub keepalive"),
                        Some(ParsedFrame::Close) => {
                            let _ = ws.close(None).await;
                            break;
                        }
                        Some(ParsedFrame::Ignore) | None => {}
                    }
                }
                Ok(Message::Ping(payload)) => {
                    deadline = tokio::time::Instant::now()
                        + Duration::from_secs(keepalive_secs + KEEPALIVE_GRACE_SECS);
                    if let Err(err) = ws.send(Message::Pong(payload)).await {
                        warn!("Не удалось отправить WS Pong в EventSub: {err}");
                        break;
                    }
                }
                Ok(Message::Close(_)) => {
                    let _ = tx.send(TwitchEvent::Disconnected {
                        reason: "Сервер Twitch закрыл EventSub, переподключаюсь...".into(),
                    });
                    break;
                }
                Err(err) => {
                    warn!("EventSub WS ошибка: {err}");
                    let _ = tx.send(TwitchEvent::Disconnected {
                        reason: format!("Ошибка Twitch WS, переподключаюсь ({backoff_sec}с)..."),
                    });
                    break;
                }
                _ => {}
            }
        }

        tokio::select! {
            _ = &mut stop_rx => return,
            _ = tokio::time::sleep(Duration::from_secs(backoff_sec)) => {}
        }
        backoff_sec = (backoff_sec * 2).min(30);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_real_twitch_redemption_payload() {
        let raw = r#"{
            "metadata": { "message_type": "notification" },
            "payload": {
                "subscription": { "type": "channel.channel_points_custom_reward_redemption.add" },
                "event": {
                    "id": "redemp-42",
                    "user_id": "1001",
                    "user_login": "viewer_ru",
                    "user_name": "ViewerRU",
                    "user_input": "https://youtu.be/dQw4w9WgXcQ",
                    "reward": { "id": "reward-99", "title": "Заказ музыки" }
                }
            }
        }"#;

        assert_eq!(
            parse_eventsub_frame(raw),
            Some(ParsedFrame::Event {
                message_id: None,
                event: TwitchEvent::Redemption(RedemptionEvent {
                    redemption_id: "redemp-42".into(),
                    reward_id: "reward-99".into(),
                    user_id: "1001".into(),
                    user_login: "viewer_ru".into(),
                    user_name: "ViewerRU".into(),
                    user_input: "https://youtu.be/dQw4w9WgXcQ".into(),
                }),
            })
        );
    }

    #[test]
    fn parses_real_twitch_chat_message_with_mod_badge() {
        let raw = r#"{
            "metadata": { "message_type": "notification" },
            "payload": {
                "subscription": { "type": "channel.chat.message" },
                "event": {
                    "chatter_user_id": "777",
                    "chatter_user_login": "mod_alex",
                    "chatter_user_name": "ModAlex",
                    "message": { "text": "!skip" },
                    "badges": [{ "set_id": "moderator", "id": "1" }]
                }
            }
        }"#;

        assert_eq!(
            parse_eventsub_frame(raw),
            Some(ParsedFrame::Event {
                message_id: None,
                event: TwitchEvent::ChatMessage(ChatMessageEvent {
                    user_id: "777".into(),
                    user_login: "mod_alex".into(),
                    user_name: "ModAlex".into(),
                    text: "!skip".into(),
                    is_mod_or_broadcaster: true,
                }),
            })
        );
    }

    #[test]
    fn parses_welcome_reconnect_and_revocation() {
        let welcome = r#"{"metadata":{"message_type":"session_welcome"},"payload":{"session":{"id":"sess_1","keepalive_timeout_seconds":30}}}"#;
        assert_eq!(
            parse_eventsub_frame(welcome),
            Some(ParsedFrame::Welcome {
                session_id: "sess_1".into(),
                keepalive_secs: 30,
            })
        );

        let welcome_default =
            r#"{"metadata":{"message_type":"session_welcome"},"payload":{"session":{"id":"sess_2"}}}"#;
        assert_eq!(
            parse_eventsub_frame(welcome_default),
            Some(ParsedFrame::Welcome {
                session_id: "sess_2".into(),
                keepalive_secs: 30,
            })
        );

        let reconnect = r#"{"metadata":{"message_type":"session_reconnect"},"payload":{"session":{"reconnect_url":"wss://new.twitch.tv/ws"}}}"#;
        assert_eq!(
            parse_eventsub_frame(reconnect),
            Some(ParsedFrame::Reconnect("wss://new.twitch.tv/ws".into()))
        );

        let revoked = r#"{"metadata":{"message_id":"rev-1","message_type":"revocation"},"payload":{"subscription":{"type":"channel.chat.message","status":"authorization_revoked"}}}"#;
        assert_eq!(
            parse_eventsub_frame(revoked),
            Some(ParsedFrame::Event {
                message_id: Some("rev-1".into()),
                event: TwitchEvent::Revoked {
                    sub_type: "channel.chat.message".into(),
                    status: "authorization_revoked".into(),
                },
            })
        );
    }

    #[test]
    fn seen_message_ids_deduplicates_and_respects_ttl_and_cap() {
        let t0 = Instant::now();
        let mut seen = SeenMessageIds::new(Duration::from_secs(60), 2);

        assert!(seen.mark_if_new("m1", t0));
        assert!(!seen.mark_if_new("m1", t0 + Duration::from_secs(1)));
        assert!(seen.mark_if_new("m2", t0 + Duration::from_secs(2)));
        // Evicts m1 due to cap=2
        assert!(seen.mark_if_new("m3", t0 + Duration::from_secs(3)));
        assert!(!seen.mark_if_new("m2", t0 + Duration::from_secs(4)));
        assert!(seen.mark_if_new("m1", t0 + Duration::from_secs(5)));
        // After TTL expires, m3 becomes new again
        assert!(seen.mark_if_new("m3", t0 + Duration::from_secs(65)));
    }
}
