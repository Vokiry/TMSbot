//! Twitch Helix REST API client:
//! - Automatic `401 Unauthorized` token refresh + single retry on every Helix endpoint
//! - EventSub WebSocket subscriptions
//! - Full Channel Points rewards listing (`GET`), creation (`POST`), update (`PATCH`), delete (`DELETE`)
//! - Smart reward lifecycle (find/create, sync settings, duplicate detection, auto-pause/unpause,
//!   pending `UNFULFILLED` recovery)
//! - Redemption fulfillment & automatic Channel Points refund (`CANCELED`)
//! - Chat announcements with HTTP status checking

use crate::triggers::twitch::auth::TwitchAuth;
use reqwest::{RequestBuilder, Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::time::Duration;
use tokio::sync::Mutex;
use tracing::{info, warn};

const HELIX_BASE: &str = "https://api.twitch.tv/helix";
const MAX_REWARD_TITLE_CHARS: usize = 45;
const MAX_REWARD_PROMPT_CHARS: usize = 200;
pub const DEFAULT_REWARD_PROMPT: &str =
    "Ссылка (YouTube / VK Video / Rutube / SoundCloud) или название трека";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CustomReward {
    pub id: String,
    pub title: String,
    pub cost: u32,
    pub prompt: String,
    pub is_enabled: bool,
    pub is_paused: bool,
    pub is_user_input_required: bool,
    /// `true` if created by our Client ID (supports edit, delete, auto-pause, and auto-refund).
    pub is_manageable: bool,
}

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
    pub user_login: String,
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
        return "Награда с таким названием уже существует в Twitch (регистр букв не важен). Выберите её из списка наград, удалите старую в Twitch или измените название.".to_string();
    }
    if upper.contains("MAX_REWARD_COUNT") || upper.contains("50 CUSTOM REWARDS") {
        return "На канале достигнут лимит Twitch (50 пользовательских наград, включая выключенные). Удалите одну ненужную награду в Twitch.".to_string();
    }
    if status == 401 {
        return "Ошибка авторизации Twitch (401): выйдите из аккаунта и войдите заново.".to_string();
    }
    if status == 403 {
        if upper.contains("CLIENT") || upper.contains("CREATED BY") || upper.contains("MANAGE") {
            return "Управлять, удалять и возвращать баллы можно только для наград, созданных этим приложением.".to_string();
        }
        return format!("Нет прав на управление наградой Twitch (403): {body}");
    }
    format!("Ошибка Twitch API ({status}): {body}")
}

pub struct TwitchApi {
    client: reqwest::Client,
}

impl Default for TwitchApi {
    fn default() -> Self {
        Self::new()
    }
}

impl TwitchApi {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(20))
            .build()
            .unwrap_or_default();
        Self { client }
    }

    /// Execute a Twitch Helix HTTP request using the shared `TwitchAuth` instance with
    /// automatic `401 Unauthorized` refresh + single retry.
    async fn send_authed<F>(&self, auth: &Mutex<TwitchAuth>, build: F) -> Result<Response, String>
    where
        F: Fn(&reqwest::Client, &str, &str) -> RequestBuilder,
    {
        let (cid, token) = {
            let mut a = auth.lock().await;
            let cid = a.client_id().to_string();
            let tok = a.ensure_access_token().await?;
            (cid, tok)
        };
        let resp = build(&self.client, &cid, &token)
            .send()
            .await
            .map_err(|e| format!("Ошибка сети Twitch API: {e}"))?;

        if resp.status() == StatusCode::UNAUTHORIZED {
            warn!("Twitch Helix вернул 401 — обновляю access_token и повторяю запрос");
            let (fresh_cid, fresh_token) = {
                let mut a = auth.lock().await;
                let cid = a.client_id().to_string();
                let tok = a.refresh().await?;
                (cid, tok)
            };
            return build(&self.client, &fresh_cid, &fresh_token)
                .send()
                .await
                .map_err(|e| format!("Ошибка сети Twitch API (retry): {e}"));
        }

        Ok(resp)
    }

    pub async fn create_eventsub_subscription(
        &self,
        auth: &Mutex<TwitchAuth>,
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
            .send_authed(auth, |c, cid, tok| {
                c.post(format!("{HELIX_BASE}/eventsub/subscriptions"))
                    .header("Authorization", format!("Bearer {tok}"))
                    .header("Client-Id", cid)
                    .json(&payload)
            })
            .await?;

        let status = resp.status().as_u16();
        if status == 200 || status == 202 || status == 409 {
            info!("EventSub подписка активна: {sub_type}");
            return Ok(());
        }
        let body = resp.text().await.unwrap_or_default();
        Err(format!("EventSub {sub_type} ошибка ({status}): {body}"))
    }

    /// Fetch ALL Channel Points custom rewards for the broadcaster, marking which ones were
    /// created by our Client ID (`is_manageable = true`, supporting edit/delete/auto-refund).
    pub async fn list_all_rewards(
        &self,
        auth: &Mutex<TwitchAuth>,
        broadcaster_id: &str,
    ) -> Result<Vec<CustomReward>, String> {
        let all_raw = self
            .list_rewards_raw(auth, broadcaster_id, false)
            .await
            .map_err(|(st, body)| explain_reward_error(st, &body))?;

        let manageable_ids: HashSet<String> = self
            .list_rewards_raw(auth, broadcaster_id, true)
            .await
            .unwrap_or_default()
            .into_iter()
            .filter_map(|v| v.get("id").and_then(Value::as_str).map(ToString::to_string))
            .collect();

        let mut rewards: Vec<CustomReward> = all_raw
            .into_iter()
            .filter_map(|v| {
                let id = v.get("id")?.as_str()?.to_string();
                let is_manageable = manageable_ids.contains(&id);
                Some(CustomReward {
                    id,
                    title: v
                        .get("title")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    cost: v
                        .get("cost")
                        .and_then(Value::as_u64)
                        .unwrap_or(1)
                        .min(u32::MAX as u64) as u32,
                    prompt: v
                        .get("prompt")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    is_enabled: v
                        .get("is_enabled")
                        .and_then(Value::as_bool)
                        .unwrap_or(true),
                    is_paused: v
                        .get("is_paused")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    is_user_input_required: v
                        .get("is_user_input_required")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    is_manageable,
                })
            })
            .collect();

        // Sort: manageable first, then enabled, then cost ascending, then title
        rewards.sort_by(|a, b| {
            b.is_manageable
                .cmp(&a.is_manageable)
                .then_with(|| b.is_enabled.cmp(&a.is_enabled))
                .then_with(|| a.cost.cmp(&b.cost))
                .then_with(|| a.title.to_lowercase().cmp(&b.title.to_lowercase()))
        });

        Ok(rewards)
    }

    /// Find existing reward (by saved ID — manageable or read-only — or manageable by case-insensitive
    /// title), sync its settings if manageable, or create a brand-new manageable reward.
    /// If a manually-created Twitch reward already uses the same title (case-insensitive), falls
    /// back cleanly to read-only listening with a clear explanation.
    #[allow(clippy::too_many_arguments)]
    pub async fn ensure_reward(
        &self,
        auth: &Mutex<TwitchAuth>,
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
        let manageable = match self.list_rewards_raw(auth, broadcaster_id, true).await {
            Ok(list) => list,
            Err((status, body)) => {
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
                    auth,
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

        // 1b. If streamer explicitly picked a manual (read-only) reward by ID, honor that choice!
        if !saved_reward_id.is_empty() {
            let all = self
                .list_rewards_raw(auth, broadcaster_id, false)
                .await
                .unwrap_or_default();
            if let Some(r) = all
                .iter()
                .find(|r| r.get("id").and_then(Value::as_str) == Some(saved_reward_id))
            {
                let actual_title = r
                    .get("title")
                    .and_then(Value::as_str)
                    .unwrap_or(&clean_title);
                let note = format!(
                    "Выбрана ручная награда «{actual_title}» (режим чтения: авто-возврат и авто-пауза отключены)."
                );
                info!("{note}");
                return Ok(EnsureRewardResult {
                    reward_id: saved_reward_id.to_string(),
                    manageable: false,
                    note: Some(note),
                });
            }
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
            .send_authed(auth, |c, cid, tok| {
                c.post(format!("{HELIX_BASE}/channel_points/custom_rewards"))
                    .query(&[("broadcaster_id", broadcaster_id)])
                    .header("Authorization", format!("Bearer {tok}"))
                    .header("Client-Id", cid)
                    .json(&body)
            })
            .await?;

        if create_resp.status().is_success() {
            let created: Value = create_resp.json().await.unwrap_or_default();
            let id = created
                .pointer("/data/0/id")
                .and_then(Value::as_str)
                .ok_or_else(|| "Twitch не вернул ID созданной награды".to_string())?;
            info!("Создана награда Twitch '{clean_title}': {id} ({clean_cost} баллов)");
            if !unpause_now {
                let _ = self
                    .set_reward_paused(auth, broadcaster_id, id, true)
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
                .list_rewards_raw(auth, broadcaster_id, false)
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
                    "Награда «{actual_title}» создана вручную в Twitch — слушаю заказы в режиме чтения (авто-возврат и авто-пауза отключены). Удалите ручную награду в Twitch или укажите другое название и создайте управляемую."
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

    /// Create a brand-new manageable custom reward owned by our Client ID.
    pub async fn create_reward(
        &self,
        auth: &Mutex<TwitchAuth>,
        broadcaster_id: &str,
        title: &str,
        cost: u32,
        prompt: &str,
    ) -> Result<CustomReward, String> {
        let clean_title = sanitize_reward_title(title);
        let clean_cost = cost.clamp(1, 1_000_000_000);
        let clean_prompt: String = prompt.trim().chars().take(MAX_REWARD_PROMPT_CHARS).collect();

        let body = json!({
            "title": clean_title,
            "cost": clean_cost,
            "prompt": clean_prompt,
            "is_enabled": true,
            "background_color": "#89DCEB",
            "is_user_input_required": true,
            "should_redemptions_skip_request_queue": false,
        });

        let resp = self
            .send_authed(auth, |c, cid, tok| {
                c.post(format!("{HELIX_BASE}/channel_points/custom_rewards"))
                    .query(&[("broadcaster_id", broadcaster_id)])
                    .header("Authorization", format!("Bearer {tok}"))
                    .header("Client-Id", cid)
                    .json(&body)
            })
            .await?;

        if !resp.status().is_success() {
            let st = resp.status().as_u16();
            let text = resp.text().await.unwrap_or_default();
            return Err(explain_reward_error(st, &text));
        }

        let created: Value = resp.json().await.unwrap_or_default();
        let item = created
            .pointer("/data/0")
            .ok_or_else(|| "Twitch не вернул созданную награду".to_string())?;
        let id = item
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| "Twitch не вернул ID созданной награды".to_string())?
            .to_string();

        info!("Создана управляемая награда Twitch '{clean_title}': {id} ({clean_cost} баллов)");
        Ok(CustomReward {
            id,
            title: item
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or(&clean_title)
                .to_string(),
            cost: item
                .get("cost")
                .and_then(Value::as_u64)
                .unwrap_or(clean_cost as u64)
                .min(u32::MAX as u64) as u32,
            prompt: item
                .get("prompt")
                .and_then(Value::as_str)
                .unwrap_or(&clean_prompt)
                .to_string(),
            is_enabled: item
                .get("is_enabled")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            is_paused: item
                .get("is_paused")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            is_user_input_required: item
                .get("is_user_input_required")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            is_manageable: true,
        })
    }

    /// Delete a manageable custom reward created by our Client ID.
    pub async fn delete_reward(
        &self,
        auth: &Mutex<TwitchAuth>,
        broadcaster_id: &str,
        reward_id: &str,
    ) -> Result<(), String> {
        if reward_id.is_empty() {
            return Err("Не указан ID награды для удаления.".to_string());
        }
        let resp = self
            .send_authed(auth, |c, cid, tok| {
                c.delete(format!("{HELIX_BASE}/channel_points/custom_rewards"))
                    .query(&[("broadcaster_id", broadcaster_id), ("id", reward_id)])
                    .header("Authorization", format!("Bearer {tok}"))
                    .header("Client-Id", cid)
            })
            .await?;

        if !resp.status().is_success() {
            let st = resp.status().as_u16();
            let text = resp.text().await.unwrap_or_default();
            return Err(explain_reward_error(st, &text));
        }
        info!("Удалена награда Twitch: {reward_id}");
        Ok(())
    }

    async fn list_rewards_raw(
        &self,
        auth: &Mutex<TwitchAuth>,
        broadcaster_id: &str,
        only_manageable: bool,
    ) -> Result<Vec<Value>, (u16, String)> {
        let only_str = if only_manageable { "true" } else { "false" };
        let resp = self
            .send_authed(auth, |c, cid, tok| {
                c.get(format!("{HELIX_BASE}/channel_points/custom_rewards"))
                    .query(&[
                        ("broadcaster_id", broadcaster_id),
                        ("only_manageable_rewards", only_str),
                    ])
                    .header("Authorization", format!("Bearer {tok}"))
                    .header("Client-Id", cid)
            })
            .await
            .map_err(|e| (0u16, e))?;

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
        auth: &Mutex<TwitchAuth>,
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

        let payload = Value::Object(body);
        let resp = self
            .send_authed(auth, |c, cid, tok| {
                c.patch(format!("{HELIX_BASE}/channel_points/custom_rewards"))
                    .query(&[("broadcaster_id", broadcaster_id), ("id", reward_id)])
                    .header("Authorization", format!("Bearer {tok}"))
                    .header("Client-Id", cid)
                    .json(&payload)
            })
            .await?;

        if !resp.status().is_success() {
            let st = resp.status().as_u16();
            let text = resp.text().await.unwrap_or_default();
            return Err(explain_reward_error(st, &text));
        }
        Ok(())
    }

    pub async fn set_reward_paused(
        &self,
        auth: &Mutex<TwitchAuth>,
        broadcaster_id: &str,
        reward_id: &str,
        paused: bool,
    ) -> Result<(), String> {
        self.update_reward(
            auth,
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
        auth: &Mutex<TwitchAuth>,
        broadcaster_id: &str,
        reward_id: &str,
    ) -> Vec<PendingRedemption> {
        if reward_id.is_empty() {
            return Vec::new();
        }
        let Ok(resp) = self
            .send_authed(auth, |c, cid, tok| {
                c.get(format!(
                    "{HELIX_BASE}/channel_points/custom_rewards/redemptions"
                ))
                .query(&[
                    ("broadcaster_id", broadcaster_id),
                    ("reward_id", reward_id),
                    ("status", "UNFULFILLED"),
                    ("sort", "OLDEST"),
                    ("first", "20"),
                ])
                .header("Authorization", format!("Bearer {tok}"))
                .header("Client-Id", cid)
            })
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
                            user_login: item
                                .get("user_login")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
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
        auth: &Mutex<TwitchAuth>,
        broadcaster_id: &str,
        reward_id: &str,
        redemption_id: &str,
        status: &str,
    ) -> Result<(), String> {
        if redemption_id.is_empty() || reward_id.is_empty() {
            return Ok(());
        }
        let payload = json!({ "status": status });
        let resp = self
            .send_authed(auth, |c, cid, tok| {
                c.patch(format!(
                    "{HELIX_BASE}/channel_points/custom_rewards/redemptions"
                ))
                .query(&[
                    ("broadcaster_id", broadcaster_id),
                    ("reward_id", reward_id),
                    ("id", redemption_id),
                ])
                .header("Authorization", format!("Bearer {tok}"))
                .header("Client-Id", cid)
                .json(&payload)
            })
            .await?;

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
        auth: &Mutex<TwitchAuth>,
        broadcaster_id: &str,
        sender_id: &str,
        message: &str,
    ) {
        if broadcaster_id.is_empty() || sender_id.is_empty() || message.trim().is_empty() {
            return;
        }
        let payload = json!({
            "broadcaster_id": broadcaster_id,
            "sender_id": sender_id,
            "message": message,
        });

        match self
            .send_authed(auth, |c, cid, tok| {
                c.post(format!("{HELIX_BASE}/chat/messages"))
                    .header("Authorization", format!("Bearer {tok}"))
                    .header("Client-Id", cid)
                    .json(&payload)
            })
            .await
        {
            Ok(resp) if resp.status().is_success() => {}
            Ok(resp) => {
                let st = resp.status();
                let body = resp.text().await.unwrap_or_default();
                warn!("Twitch отклонил сообщение в чат ({st}): {body}");
            }
            Err(err) => {
                warn!("Не удалось отправить сообщение в чат Twitch: {err}");
            }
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

        let owner = explain_reward_error(403, "The reward was not created by this client_id");
        assert!(owner.contains("созданных этим приложением"));
    }
}
