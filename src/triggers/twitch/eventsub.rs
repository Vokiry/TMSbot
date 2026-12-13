//! Twitch EventSub WebSocket client.
//!
//! Properly parses `msg["payload"]["subscription"]` and `msg["payload"]["event"]` per Twitch's
//! EventSub WS specification, handles `session_reconnect`, and never sends forbidden text frames.

use futures_util::StreamExt;
use serde_json::Value;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, info, warn};

pub const EVENTSUB_WS_URL: &str = "wss://eventsub.wss.twitch.tv/ws";
pub const SUB_REDEMPTION: &str = "channel.channel_points_custom_reward_redemption.add";
pub const SUB_CHAT_MESSAGE: &str = "channel.chat.message";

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
    SessionWelcome { session_id: String, is_reconnect: bool },
    Redemption(RedemptionEvent),
    ChatMessage(ChatMessageEvent),
    Revoked { sub_type: String, status: String },
    Disconnected { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ParsedFrame {
    Welcome(String),
    Reconnect(String),
    Keepalive,
    Event(TwitchEvent),
    Close,
    Ignore,
}

fn parse_eventsub_frame(raw: &str) -> Option<ParsedFrame> {
    let msg: Value = serde_json::from_str(raw).ok()?;
    let mtype = msg.pointer("/metadata/message_type").and_then(Value::as_str)?;
    let payload = msg.get("payload")?;

    match mtype {
        "session_welcome" => {
            let sid = payload.pointer("/session/id").and_then(Value::as_str)?;
            Some(ParsedFrame::Welcome(sid.to_string()))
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
            Some(ParsedFrame::Event(TwitchEvent::Revoked { sub_type, status }))
        }
        "notification" => {
            let sub_type = payload
                .pointer("/subscription/type")
                .and_then(Value::as_str)?;
            let ev = payload.get("event")?;
            match sub_type {
                SUB_REDEMPTION => Some(ParsedFrame::Event(TwitchEvent::Redemption(
                    RedemptionEvent {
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
                    },
                ))),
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
                    Some(ParsedFrame::Event(TwitchEvent::ChatMessage(
                        ChatMessageEvent {
                            user_id: str_field(ev, "chatter_user_id"),
                            user_login: str_field(ev, "chatter_user_login"),
                            user_name: str_field(ev, "chatter_user_name"),
                            text: ev
                                .pointer("/message/text")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                            is_mod_or_broadcaster,
                        },
                    )))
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

/// Run the EventSub WebSocket client loop with automatic reconnects until `stop_rx` fires.
pub async fn run_eventsub_loop(
    tx: mpsc::UnboundedSender<TwitchEvent>,
    mut stop_rx: oneshot::Receiver<()>,
) {
    let mut reconnect_url: Option<String> = None;
    let mut backoff_sec = 2u64;

    loop {
        let (url, is_reconnect) = match reconnect_url.take() {
            Some(u) => (u, true),
            None => (EVENTSUB_WS_URL.to_string(), false),
        };

        info!("Подключение к Twitch EventSub: {url}");
        let ws = match tokio::select! {
            _ = &mut stop_rx => {
                let _ = tx.send(TwitchEvent::Disconnected { reason: "Остановлено".into() });
                return;
            }
            res = connect_async(&url) => res,
        } {
            Ok((stream, _)) => {
                backoff_sec = 2;
                stream
            }
            Err(err) => {
                warn!("EventSub ошибка подключения: {err}, повтор через {backoff_sec}с");
                let _ = tx.send(TwitchEvent::Disconnected {
                    reason: format!("Переподключение ({err})..."),
                });
                tokio::select! {
                    _ = &mut stop_rx => return,
                    _ = tokio::time::sleep(Duration::from_secs(backoff_sec)) => {}
                }
                backoff_sec = (backoff_sec * 2).min(30);
                continue;
            }
        };

        let (_sink, mut stream) = ws.split();

        loop {
            let next_msg = tokio::select! {
                _ = &mut stop_rx => {
                    let _ = tx.send(TwitchEvent::Disconnected { reason: "Остановлено".into() });
                    return;
                }
                item = stream.next() => item,
            };

            let Some(msg_res) = next_msg else {
                warn!("EventSub поток закрыт, переподключаюсь...");
                break;
            };

            match msg_res {
                Ok(Message::Text(txt)) => match parse_eventsub_frame(&txt) {
                    Some(ParsedFrame::Welcome(session_id)) => {
                        info!("EventSub session_welcome: {session_id}");
                        let _ = tx.send(TwitchEvent::SessionWelcome {
                            session_id,
                            is_reconnect,
                        });
                    }
                    Some(ParsedFrame::Reconnect(new_url)) => {
                        info!("EventSub запросил миграцию: {new_url}");
                        reconnect_url = Some(new_url);
                        break;
                    }
                    Some(ParsedFrame::Event(ev)) => {
                        let _ = tx.send(ev);
                    }
                    Some(ParsedFrame::Keepalive) => debug!("EventSub keepalive"),
                    Some(ParsedFrame::Close) => break,
                    Some(ParsedFrame::Ignore) | None => {}
                },
                Ok(Message::Close(_)) => break,
                Err(err) => {
                    warn!("EventSub WS ошибка: {err}");
                    break;
                }
                _ => {}
            }
        }

        if reconnect_url.is_none() {
            tokio::select! {
                _ = &mut stop_rx => return,
                _ = tokio::time::sleep(Duration::from_secs(backoff_sec)) => {}
            }
            backoff_sec = (backoff_sec * 2).min(30);
        }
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
            Some(ParsedFrame::Event(TwitchEvent::Redemption(
                RedemptionEvent {
                    redemption_id: "redemp-42".into(),
                    reward_id: "reward-99".into(),
                    user_id: "1001".into(),
                    user_login: "viewer_ru".into(),
                    user_name: "ViewerRU".into(),
                    user_input: "https://youtu.be/dQw4w9WgXcQ".into(),
                }
            )))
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
            Some(ParsedFrame::Event(TwitchEvent::ChatMessage(
                ChatMessageEvent {
                    user_id: "777".into(),
                    user_login: "mod_alex".into(),
                    user_name: "ModAlex".into(),
                    text: "!skip".into(),
                    is_mod_or_broadcaster: true,
                }
            )))
        );
    }

    #[test]
    fn parses_welcome_reconnect_and_revocation() {
        let welcome = r#"{"metadata":{"message_type":"session_welcome"},"payload":{"session":{"id":"sess_1"}}}"#;
        assert_eq!(
            parse_eventsub_frame(welcome),
            Some(ParsedFrame::Welcome("sess_1".into()))
        );

        let reconnect = r#"{"metadata":{"message_type":"session_reconnect"},"payload":{"session":{"reconnect_url":"wss://new.twitch.tv/ws"}}}"#;
        assert_eq!(
            parse_eventsub_frame(reconnect),
            Some(ParsedFrame::Reconnect("wss://new.twitch.tv/ws".into()))
        );

        let revoked = r#"{"metadata":{"message_type":"revocation"},"payload":{"subscription":{"type":"channel.chat.message","status":"authorization_revoked"}}}"#;
        assert_eq!(
            parse_eventsub_frame(revoked),
            Some(ParsedFrame::Event(TwitchEvent::Revoked {
                sub_type: "channel.chat.message".into(),
                status: "authorization_revoked".into(),
            }))
        );
    }
}
