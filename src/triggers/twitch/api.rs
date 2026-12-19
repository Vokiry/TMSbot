//! Twitch Helix REST API client:
//! - EventSub WebSocket subscriptions
//! - Smart Channel Points reward lifecycle (find/create, sync settings, duplicate detection,
//!   auto-pause on bot stop / auto-unpause on start, pending UNFULFILLED recovery)
//! - Redemption fulfillment & automatic Channel Points refund (`CANCELED`)
//! - Chat announcements

use crate::triggers::twitch::auth::effective_client_id;
use serde_json::{json, Value};
use std::time::Duration;
use tracing::{info, warn};

const HELIX_BASE: &str = "https://api.twitch.tv/helix";

#[derive(Debug, Clone)]
pub struct EnsureRewardResult {
    pub reward_id: String,
    /// `true` if owned by our Client ID (supports auto-refund, auto-pause, title/cost sync).
    pub manageable: bool,
    pub note: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PendingRedemption {
    pub id: String,
    pub reward_id: String,
    pub user_id: String,
    pub user_name: String,
    pub user_input: String,
}

pub struct TwitchApi {
    client: reqwest::Client,
    client_id: String,
}

impl TwitchApi {
    pub fn new(client_id: impl Into<String>) -> Self {
        let cid = effective_client_id(&client_id.into());
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(20))
            .build()
            .unwrap_or_default();
        Self {
            client,
            client_id: cid,
        }
    }

    pub async fn create_eventsub_subscription(
        &self,
        access_token: &str,
        sub_type: &str,
        version: &str,
        condition: Value,
        session_id: &str,
    ) -> Result<(), String> {
        let payload = json!({
            "type": sub_type,
            "version": version,
            "condition": condition,
            "transport": {
                "method": "websocket",
                "session_id": session_id,
            }
        });

        let resp = self
            .client
            .post(format!("{HELIX_BASE}/eventsub/subscriptions"))
            .header("Authorization", format!("Bearer {access_token}"))
            .header("Client-Id", &self.client_id)
            .json(&payload)
            .send()
            .await
            .map_err(|e| format!("EventSub POST error: {e}"))?;

        let status = resp.status().as_u16();
        if status == 200 || status == 202 || status == 409 {
            info!("EventSub подписка активна: {sub_type}");
            return Ok(());
        }
        let body = resp.text().await.unwrap_or_default();
        Err(format!("EventSub {sub_type} ошибка ({status}): {body}"))
    }

    /// Find existing manageable reward (by saved ID or title), sync its settings, or create one.
    /// If a manually-created Twitch reward already uses the exact same title, falls back cleanly
    /// to read-only listening with a clear explanation instead of silently breaking.
    #[allow(clippy::too_many_arguments)]
    pub async fn ensure_reward(
        &self,
        access_token: &str,
        broadcaster_id: &str,
        saved_reward_id: &str,
        title: &str,
        cost: u32,
        prompt: &str,
        unpause_now: bool,
    ) -> Result<EnsureRewardResult, String> {
        // 1. Check manageable rewards owned by our Client ID
        let manageable = self
            .list_rewards(access_token, broadcaster_id, true)
            .await
            .unwrap_or_default();

        let existing = manageable
            .iter()
            .find(|r| {
                !saved_reward_id.is_empty()
                    && r.get("id").and_then(Value::as_str) == Some(saved_reward_id)
            })
            .or_else(|| {
                manageable
                    .iter()
                    .find(|r| r.get("title").and_then(Value::as_str) == Some(title))
            });

        if let Some(r) = existing
            && let Some(id) = r.get("id").and_then(Value::as_str)
        {
            info!("Управляемая награда Twitch '{title}' найдена: {id}");
            let _ = self
                .update_reward(
                    access_token,
                    broadcaster_id,
                    id,
                    Some(title),
                    Some(cost),
                    Some(prompt),
                    if unpause_now { Some(false) } else { None },
                )
                .await;
            return Ok(EnsureRewardResult {
                reward_id: id.to_string(),
                manageable: true,
                note: None,
            });
        }

        // 2. Try creating a brand-new manageable reward
        let body = json!({
            "title": title,
            "cost": cost,
            "prompt": prompt,
            "background_color": "#89DCEB",
            "is_user_input_required": true,
            "is_paused": !unpause_now,
            "should_redemptions_skip_request_queue": false,
        });

        let create_resp = self
            .client
            .post(format!("{HELIX_BASE}/channel_points/custom_rewards"))
            .query(&[("broadcaster_id", broadcaster_id)])
            .header("Authorization", format!("Bearer {access_token}"))
            .header("Client-Id", &self.client_id)
            .json(&body)
            .send()
            .await
            .map_err(|e| format!("Ошибка create_reward: {e}"))?;

        if create_resp.status().is_success() {
            let created: Value = create_resp.json().await.unwrap_or_default();
            let id = created
                .pointer("/data/0/id")
                .and_then(Value::as_str)
                .ok_or_else(|| "Twitch не вернул ID награды".to_string())?;
            info!("Создана награда Twitch '{title}': {id} ({cost} баллов)");
            return Ok(EnsureRewardResult {
                reward_id: id.to_string(),
                manageable: true,
                note: None,
            });
        }

        let status = create_resp.status();
        let text = create_resp.text().await.unwrap_or_default();

        // 3. Handle duplicate title (streamer created a manual reward with the same name)
        if text.contains("CREATE_CUSTOM_REWARD_DUPLICATE_REWARD") {
            let all = self
                .list_rewards(access_token, broadcaster_id, false)
                .await
                .unwrap_or_default();
            if let Some(r) = all
                .iter()
                .find(|r| r.get("title").and_then(Value::as_str) == Some(title))
                && let Some(id) = r.get("id").and_then(Value::as_str)
            {
                let note = format!(
                    "Награда «{title}» создана вручную в Twitch — слушаю заказы в режиме чтения (авто-возврат и авто-пауза отключены). Удалите ручную награду или смените название, чтобы бот управлял ею сам."
                );
                warn!("{note}");
                return Ok(EnsureRewardResult {
                    reward_id: id.to_string(),
                    manageable: false,
                    note: Some(note),
                });
            }
        }

        Err(format!("Не удалось создать награду ({status}): {text}"))
    }

    async fn list_rewards(
        &self,
        access_token: &str,
        broadcaster_id: &str,
        only_manageable: bool,
    ) -> Result<Vec<Value>, String> {
        let resp = self
            .client
            .get(format!("{HELIX_BASE}/channel_points/custom_rewards"))
            .query(&[
                ("broadcaster_id", broadcaster_id),
                (
                    "only_manageable_rewards",
                    if only_manageable { "true" } else { "false" },
                ),
            ])
            .header("Authorization", format!("Bearer {access_token}"))
            .header("Client-Id", &self.client_id)
            .send()
            .await
            .map_err(|e| format!("Ошибка list_rewards: {e}"))?;

        if !resp.status().is_success() {
            return Err(format!("list_rewards HTTP {}", resp.status().as_u16()));
        }
        let body: Value = resp.json().await.unwrap_or_default();
        Ok(body
            .get("data")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn update_reward(
        &self,
        access_token: &str,
        broadcaster_id: &str,
        reward_id: &str,
        title: Option<&str>,
        cost: Option<u32>,
        prompt: Option<&str>,
        is_paused: Option<bool>,
    ) -> Result<(), String> {
        if reward_id.is_empty() {
            return Ok(());
        }
        let mut body = serde_json::Map::new();
        if let Some(t) = title {
            body.insert("title".into(), json!(t));
        }
        if let Some(c) = cost {
            body.insert("cost".into(), json!(c.max(1)));
        }
        if let Some(p) = prompt {
            body.insert("prompt".into(), json!(p));
        }
        if let Some(paused) = is_paused {
            body.insert("is_paused".into(), json!(paused));
        }
        if body.is_empty() {
            return Ok(());
        }

        let resp = self
            .client
            .patch(format!("{HELIX_BASE}/channel_points/custom_rewards"))
            .query(&[("broadcaster_id", broadcaster_id), ("id", reward_id)])
            .header("Authorization", format!("Bearer {access_token}"))
            .header("Client-Id", &self.client_id)
            .json(&Value::Object(body))
            .send()
            .await
            .map_err(|e| format!("Ошибка update_reward: {e}"))?;

        if !resp.status().is_success() {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("update_reward ({st}): {text}"));
        }
        Ok(())
    }

    pub async fn set_reward_paused(
        &self,
        access_token: &str,
        broadcaster_id: &str,
        reward_id: &str,
        paused: bool,
    ) -> Result<(), String> {
        self.update_reward(
            access_token,
            broadcaster_id,
            reward_id,
            None,
            None,
            None,
            Some(paused),
        )
        .await
    }

    /// Fetch pending `UNFULFILLED` redemptions (e.g. orders made right before the bot started).
    pub async fn get_unfulfilled_redemptions(
        &self,
        access_token: &str,
        broadcaster_id: &str,
        reward_id: &str,
    ) -> Vec<PendingRedemption> {
        if reward_id.is_empty() {
            return Vec::new();
        }
        let Ok(resp) = self
            .client
            .get(format!(
                "{HELIX_BASE}/channel_points/custom_rewards/redemptions"
            ))
            .query(&[
                ("broadcaster_id", broadcaster_id),
                ("reward_id", reward_id),
                ("status", "UNFULFILLED"),
                ("sort", "OLDEST"),
                ("first", "20"),
            ])
            .header("Authorization", format!("Bearer {access_token}"))
            .header("Client-Id", &self.client_id)
            .send()
            .await
        else {
            return Vec::new();
        };

        if !resp.status().is_success() {
            return Vec::new();
        }

        let body: Value = resp.json().await.unwrap_or_default();
        body.get("data")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| {
                        Some(PendingRedemption {
                            id: item.get("id")?.as_str()?.to_string(),
                            reward_id: item.pointer("/reward/id")?.as_str()?.to_string(),
                            user_id: item.get("user_id")?.as_str()?.to_string(),
                            user_name: item.get("user_name")?.as_str()?.to_string(),
                            user_input: item
                                .get("user_input")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Update redemption status to `"FULFILLED"` or `"CANCELED"` (refunds viewer's Channel Points).
    pub async fn update_redemption(
        &self,
        access_token: &str,
        broadcaster_id: &str,
        reward_id: &str,
        redemption_id: &str,
        status: &str,
    ) -> Result<(), String> {
        if redemption_id.is_empty() || reward_id.is_empty() {
            return Ok(());
        }
        let resp = self
            .client
            .patch(format!(
                "{HELIX_BASE}/channel_points/custom_rewards/redemptions"
            ))
            .query(&[
                ("broadcaster_id", broadcaster_id),
                ("reward_id", reward_id),
                ("id", redemption_id),
            ])
            .header("Authorization", format!("Bearer {access_token}"))
            .header("Client-Id", &self.client_id)
            .json(&json!({ "status": status }))
            .send()
            .await
            .map_err(|e| format!("Ошибка update_redemption: {e}"))?;

        if !resp.status().is_success() {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            warn!("Не удалось обновить статус заказа {redemption_id} -> {status} ({st}): {text}");
            return Err(format!("HTTP {st}: {text}"));
        }
        Ok(())
    }

    pub async fn send_chat_message(
        &self,
        access_token: &str,
        broadcaster_id: &str,
        sender_id: &str,
        message: &str,
    ) {
        if broadcaster_id.is_empty() || sender_id.is_empty() || message.trim().is_empty() {
            return;
        }
        let res = self
            .client
            .post(format!("{HELIX_BASE}/chat/messages"))
            .header("Authorization", format!("Bearer {access_token}"))
            .header("Client-Id", &self.client_id)
            .json(&json!({
                "broadcaster_id": broadcaster_id,
                "sender_id": sender_id,
                "message": message,
            }))
            .send()
            .await;

        if let Err(err) = res {
            warn!("Не удалось отправить сообщение в чат Twitch: {err}");
        }
    }
}
