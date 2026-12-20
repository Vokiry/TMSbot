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
const MAX_REWARD_TITLE_CHARS: usize = 45;
const MAX_REWARD_PROMPT_CHARS: usize = 200;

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

/// Sanitize reward title to satisfy Twitch Helix rules (non-empty, max 45 Unicode chars).
pub fn sanitize_reward_title(raw: &str) -> String {
    let trimmed = raw.trim();
    let base = if trimmed.is_empty() {
        "Заказ музыки"
    } else {
        trimmed
    };
    base.chars().take(MAX_REWARD_TITLE_CHARS).collect()
}

/// Case-insensitive comparison matching Twitch's unique-title check (supports Cyrillic + Latin).
pub fn eq_title_ci(a: &str, b: &str) -> bool {
    a.trim().to_lowercase() == b.trim().to_lowercase()
}

/// Convert raw Twitch Helix Custom Rewards error bodies into clear Russian guidance.
pub fn explain_reward_error(status: u16, body: &str) -> String {
    let upper = body.to_ascii_uppercase();
    if upper.contains("NOT_PARTNER_OR_AFFILIATE")
        || upper.contains("NOT A PARTNER OR AFFILIATE")
        || upper.contains("CHANNEL POINTS ARE NOT AVAILABLE")
    {
        return "Награды за баллы канала на Twitch доступны только Компаньонам (Affiliate) и Партнёрам. Чат-команды !sr работают на любых аккаунтах.".to_string();
    }
    if upper.contains("DUPLICATE_REWARD") {
        return "Награда с таким названием уже существует в Twitch (регистр букв не важен). Удалите старую награду в Twitch или измените название выше и нажмите «Применить к Twitch».".to_string();
    }
    if upper.contains("MAX_REWARD_COUNT") || upper.contains("50 CUSTOM REWARDS") {
        return "На канале достигнут лимит Twitch (50 пользовательских наград, включая выключенные). Удалите одну ненужную награду в Twitch.".to_string();
    }
    if status == 401 {
        return "Ошибка авторизации Twitch (401): выйдите из аккаунта и войдите заново.".to_string();
    }
    if status == 403 {
        return format!("Нет прав на управление наградой Twitch (403): {body}");
    }
    format!("Ошибка Twitch API ({status}): {body}")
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

    /// Find existing manageable reward (by saved ID or case-insensitive title), sync its settings,
    /// or create one via `POST /helix/channel_points/custom_rewards`.
    /// If a manually-created Twitch reward already uses the same title (case-insensitive), falls
    /// back cleanly to read-only listening with a clear explanation.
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
        let clean_title = sanitize_reward_title(title);
        let clean_cost = cost.clamp(1, 1_000_000_000);
        let clean_prompt: String = prompt.trim().chars().take(MAX_REWARD_PROMPT_CHARS).collect();

        // 1. Check manageable rewards owned by our Client ID
        let manageable = match self.list_rewards(access_token, broadcaster_id, true).await {
            Ok(list) => list,
            Err((status, body)) => {
                // Non-Affiliate/Partner or 401 fails right here — surface clear message early!
                if status == 401 || status == 403 {
                    return Err(explain_reward_error(status, &body));
                }
                warn!("list_rewards(manageable) вернул {status}: {body}");
                Vec::new()
            }
        };

        let existing = manageable
            .iter()
            .find(|r| {
                !saved_reward_id.is_empty()
                    && r.get("id").and_then(Value::as_str) == Some(saved_reward_id)
            })
            .or_else(|| {
                manageable.iter().find(|r| {
                    r.get("title")
                        .and_then(Value::as_str)
                        .is_some_and(|t| eq_title_ci(t, &clean_title))
                })
            });

        if let Some(r) = existing
            && let Some(id) = r.get("id").and_then(Value::as_str)
        {
            info!("Управляемая награда Twitch '{clean_title}' найдена: {id}");
            if let Err(err) = self
                .update_reward(
                    access_token,
                    broadcaster_id,
                    id,
                    Some(&clean_title),
                    Some(clean_cost),
                    Some(&clean_prompt),
                    Some(true),
                    if unpause_now { Some(false) } else { None },
                )
                .await
            {
                warn!("Не удалось синхронизировать параметры награды {id}: {err}");
            }
            return Ok(EnsureRewardResult {
                reward_id: id.to_string(),
                manageable: true,
                note: None,
            });
        }

        // 2. Create a brand-new manageable reward.
        // Note: Twitch POST /channel_points/custom_rewards accepts `is_enabled` (NOT `is_paused`).
        let body = json!({
            "title": clean_title,
            "cost": clean_cost,
            "prompt": clean_prompt,
            "is_enabled": true,
            "background_color": "#89DCEB",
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
            .map_err(|e| format!("Ошибка сети при создании награды: {e}"))?;

        if create_resp.status().is_success() {
            let created: Value = create_resp.json().await.unwrap_or_default();
            let id = created
                .pointer("/data/0/id")
                .and_then(Value::as_str)
                .ok_or_else(|| "Twitch не вернул ID созданной награды".to_string())?;
            info!("Создана награда Twitch '{clean_title}': {id} ({clean_cost} баллов)");
            if !unpause_now {
                let _ = self
                    .set_reward_paused(access_token, broadcaster_id, id, true)
                    .await;
            }
            return Ok(EnsureRewardResult {
                reward_id: id.to_string(),
                manageable: true,
                note: None,
            });
        }

        let status = create_resp.status().as_u16();
        let text = create_resp.text().await.unwrap_or_default();
        warn!("create_reward({clean_title}) HTTP {status}: {text}");

        // 3. Handle duplicate title (case-insensitive) — streamer created a manual reward
        if text.to_ascii_uppercase().contains("DUPLICATE_REWARD") {
            let all = self
                .list_rewards(access_token, broadcaster_id, false)
                .await
                .unwrap_or_default();
            if let Some(r) = all.iter().find(|r| {
                r.get("title")
                    .and_then(Value::as_str)
                    .is_some_and(|t| eq_title_ci(t, &clean_title))
            }) && let Some(id) = r.get("id").and_then(Value::as_str)
            {
                let actual_title = r
                    .get("title")
                    .and_then(Value::as_str)
                    .unwrap_or(&clean_title);
                let note = format!(
                    "Награда «{actual_title}» создана вручную в Twitch — слушаю заказы в режиме чтения (авто-возврат и авто-пауза отключены). Удалите ручную награду в Twitch или укажите другое название выше и нажмите «Применить к Twitch»."
                );
                warn!("{note}");
                return Ok(EnsureRewardResult {
                    reward_id: id.to_string(),
                    manageable: false,
                    note: Some(note),
                });
            }
        }

        Err(explain_reward_error(status, &text))
    }

    async fn list_rewards(
        &self,
        access_token: &str,
        broadcaster_id: &str,
        only_manageable: bool,
    ) -> Result<Vec<Value>, (u16, String)> {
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
            .map_err(|e| (0u16, format!("Ошибка list_rewards: {e}")))?;

        let status = resp.status().as_u16();
        if !resp.status().is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err((status, body));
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
        is_enabled: Option<bool>,
        is_paused: Option<bool>,
    ) -> Result<(), String> {
        if reward_id.is_empty() {
            return Ok(());
        }
        let mut body = serde_json::Map::new();
        if let Some(t) = title {
            body.insert("title".into(), json!(sanitize_reward_title(t)));
        }
        if let Some(c) = cost {
            body.insert("cost".into(), json!(c.clamp(1, 1_000_000_000)));
        }
        if let Some(p) = prompt {
            let trimmed: String = p.trim().chars().take(MAX_REWARD_PROMPT_CHARS).collect();
            body.insert("prompt".into(), json!(trimmed));
        }
        if let Some(enabled) = is_enabled {
            body.insert("is_enabled".into(), json!(enabled));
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
            let st = resp.status().as_u16();
            let text = resp.text().await.unwrap_or_default();
            return Err(explain_reward_error(st, &text));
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reward_title_sanitizes_and_compares_case_insensitively() {
        assert_eq!(sanitize_reward_title("   "), "Заказ музыки");
        assert_eq!(sanitize_reward_title(&"А".repeat(60)).chars().count(), 45);
        assert!(eq_title_ci("Заказ музыки", "заказ МУЗЫКИ"));
        assert!(!eq_title_ci("Заказ музыки", "Заказ видео"));
    }

    #[test]
    fn explains_common_twitch_reward_errors_in_russian() {
        let aff = explain_reward_error(
            403,
            r#"{"error":"Forbidden","status":403,"message":"CREATE_CUSTOM_REWARD_NOT_PARTNER_OR_AFFILIATE"}"#,
        );
        assert!(aff.contains("Affiliate"));

        let dup = explain_reward_error(400, "CREATE_CUSTOM_REWARD_DUPLICATE_REWARD");
        assert!(dup.contains("уже существует"));

        let auth = explain_reward_error(401, "Invalid OAuth token");
        assert!(auth.contains("401"));
    }
}
