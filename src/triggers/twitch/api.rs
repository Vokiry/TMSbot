//! Twitch Helix REST API client (EventSub subscriptions, Channel Point rewards, refunds, chat).

use serde_json::{json, Value};
use std::time::Duration;
use tracing::{info, warn};

const HELIX_BASE: &str = "https://api.twitch.tv/helix";

pub struct TwitchApi {
    client: reqwest::Client,
    client_id: String,
}

impl TwitchApi {
    pub fn new(client_id: impl Into<String>) -> Self {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(20))
            .build()
            .unwrap_or_default();
        Self {
            client,
            client_id: client_id.into(),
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

    /// Find existing manageable custom reward by title, or create it automatically.
    pub async fn ensure_reward(
        &self,
        access_token: &str,
        broadcaster_id: &str,
        title: &str,
        cost: u32,
        prompt: &str,
    ) -> Result<String, String> {
        let resp = self
            .client
            .get(format!("{HELIX_BASE}/channel_points/custom_rewards"))
            .query(&[
                ("broadcaster_id", broadcaster_id),
                ("only_manageable_rewards", "true"),
            ])
            .header("Authorization", format!("Bearer {access_token}"))
            .header("Client-Id", &self.client_id)
            .send()
            .await
            .map_err(|e| format!("Ошибка list_rewards: {e}"))?;

        if resp.status().is_success() {
            let body: Value = resp.json().await.unwrap_or_default();
            if let Some(arr) = body.get("data").and_then(Value::as_array) {
                for r in arr {
                    if r.get("title").and_then(Value::as_str) == Some(title)
                        && let Some(id) = r.get("id").and_then(Value::as_str)
                    {
                        info!("Награда Twitch '{title}' найдена: {id}");
                        return Ok(id.to_string());
                    }
                }
            }
        }

        let body = json!({
            "title": title,
            "cost": cost,
            "prompt": prompt,
            "background_color": "#9147FF",
            "is_user_input_required": true,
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

        if !create_resp.status().is_success() {
            let status = create_resp.status();
            let text = create_resp.text().await.unwrap_or_default();
            return Err(format!("Не удалось создать награду ({status}): {text}"));
        }

        let created: Value = create_resp.json().await.unwrap_or_default();
        let id = created
            .pointer("/data/0/id")
            .and_then(Value::as_str)
            .ok_or_else(|| "Twitch не вернул ID награды".to_string())?;
        info!("Создана награда Twitch '{title}': {id} ({cost} баллов)");
        Ok(id.to_string())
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
