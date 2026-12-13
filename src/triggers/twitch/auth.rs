//! Twitch OAuth Device Code Grant Flow (Public Client — zero client_secret, zero web server).
//!
//! Streamers sign in at `https://www.twitch.tv/activate` in 2 clicks. Access tokens auto-refresh
//! via single-use refresh tokens, and `broadcaster_user_id` is auto-detected from `/validate`.

use serde::{Deserialize, Serialize};
use std::fs;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{info, warn};

const DEVICE_URL: &str = "https://id.twitch.tv/oauth2/device";
const TOKEN_URL: &str = "https://id.twitch.tv/oauth2/token";
const VALIDATE_URL: &str = "https://id.twitch.tv/oauth2/validate";

pub const DEFAULT_SCOPES: &str =
    "channel:read:redemptions channel:manage:redemptions user:read:chat user:write:chat";

#[derive(Debug, Clone, Deserialize)]
pub struct DeviceAuthPrompt {
    pub device_code: String,
    pub user_code: String,
    pub verification_uri: String,
    #[serde(default = "default_interval")]
    pub interval: u64,
    #[serde(default = "default_expires")]
    pub expires_in: u64,
}

fn default_interval() -> u64 {
    5
}

fn default_expires() -> u64 {
    1800
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredTokens {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_at: u64,
    pub user_id: String,
    pub login: String,
    pub scopes: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ValidateResponse {
    pub user_id: String,
    pub login: String,
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub struct TwitchAuth {
    client: reqwest::Client,
    client_id: String,
    client_secret: String,
    scopes: String,
    token_path: PathBuf,
    tokens: Option<StoredTokens>,
}

impl TwitchAuth {
    pub fn new(
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        token_path: PathBuf,
    ) -> Self {
        let client = reqwest::Client::builder()
            .no_proxy() // Twitch API works directly in RU; never route through media split-proxy
            .timeout(Duration::from_secs(20))
            .build()
            .unwrap_or_default();

        let mut this = Self {
            client,
            client_id: client_id.into(),
            client_secret: client_secret.into(),
            scopes: DEFAULT_SCOPES.to_string(),
            token_path,
            tokens: None,
        };
        this.load();
        this
    }

    pub fn stored(&self) -> Option<&StoredTokens> {
        self.tokens.as_ref()
    }

    pub fn load(&mut self) -> bool {
        let Ok(raw) = fs::read_to_string(&self.token_path) else {
            return false;
        };
        let Ok(parsed) = serde_json::from_str::<StoredTokens>(&raw) else {
            return false;
        };
        self.tokens = Some(parsed);
        true
    }

    pub fn save(&self) -> std::io::Result<()> {
        let Some(ref tokens) = self.tokens else {
            return Ok(());
        };
        if let Some(parent) = self.token_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let body = serde_json::to_string_pretty(tokens)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        fs::write(&self.token_path, body)
    }

    pub fn clear(&mut self) {
        self.tokens = None;
        let _ = fs::remove_file(&self.token_path);
    }

    pub fn is_expired(&self) -> bool {
        let Some(ref t) = self.tokens else {
            return true;
        };
        now_unix() + 60 >= t.expires_at
    }

    /// Step 1 of Device Code Flow: request a `user_code` and `verification_uri`.
    pub async fn start_device_flow(&self) -> Result<DeviceAuthPrompt, String> {
        if self.client_id.trim().is_empty() {
            return Err("Не указан Twitch Client ID.".to_string());
        }
        let resp = self
            .client
            .post(DEVICE_URL)
            .form(&[
                ("client_id", self.client_id.as_str()),
                ("scopes", self.scopes.as_str()),
            ])
            .send()
            .await
            .map_err(|e| format!("Ошибка запроса device code: {e}"))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("Twitch вернул {status}: {text}"));
        }

        resp.json::<DeviceAuthPrompt>()
            .await
            .map_err(|e| format!("Ошибка разбора device code: {e}"))
    }

    /// Step 2 of Device Code Flow: poll Twitch until user approves or the code expires.
    pub async fn poll_device_token(
        &mut self,
        prompt: &DeviceAuthPrompt,
    ) -> Result<StoredTokens, String> {
        let deadline = now_unix() + prompt.expires_in.max(60);
        let mut interval = prompt.interval.max(3);

        let mut form = vec![
            ("client_id", self.client_id.as_str()),
            ("device_code", prompt.device_code.as_str()),
            ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ];
        if !self.client_secret.trim().is_empty() {
            form.push(("client_secret", self.client_secret.as_str()));
        }

        loop {
            if now_unix() >= deadline {
                return Err("Срок действия кода авторизации истёк.".to_string());
            }

            let resp = self
                .client
                .post(TOKEN_URL)
                .form(&form)
                .send()
                .await
                .map_err(|e| format!("Ошибка опроса токена: {e}"))?;

            if resp.status().as_u16() == 400 {
                let body: serde_json::Value = resp.json().await.unwrap_or_default();
                let msg = body
                    .get("message")
                    .or_else(|| body.get("error"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_ascii_lowercase();
                if msg.contains("authorization_pending") {
                    tokio::time::sleep(Duration::from_secs(interval)).await;
                    continue;
                }
                if msg.contains("slow_down") {
                    interval += 2;
                    tokio::time::sleep(Duration::from_secs(interval)).await;
                    continue;
                }
                return Err(format!("Twitch отклонил авторизацию: {body}"));
            }

            if !resp.status().is_success() {
                let status = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(format!("Ошибка получения токена ({status}): {text}"));
            }

            let body: serde_json::Value = resp
                .json()
                .await
                .map_err(|e| format!("Невалидный JSON токена: {e}"))?;
            let access_token = body
                .get("access_token")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "В ответе нет access_token".to_string())?
                .to_string();
            let refresh_token = body
                .get("refresh_token")
                .and_then(|v| v.as_str())
                .map(ToString::to_string);
            let expires_in = body
                .get("expires_in")
                .and_then(|v| v.as_u64())
                .unwrap_or(14400);

            let info = self.validate_token(&access_token).await?;
            let stored = StoredTokens {
                access_token,
                refresh_token,
                expires_at: now_unix() + expires_in,
                user_id: info.user_id,
                login: info.login,
                scopes: self.scopes.clone(),
            };
            self.tokens = Some(stored.clone());
            let _ = self.save();
            info!("Авторизован Twitch аккаунт: {} ({})", stored.login, stored.user_id);
            return Ok(stored);
        }
    }

    pub async fn validate_token(&self, access_token: &str) -> Result<ValidateResponse, String> {
        let resp = self
            .client
            .get(VALIDATE_URL)
            .header("Authorization", format!("OAuth {access_token}"))
            .send()
            .await
            .map_err(|e| format!("Ошибка /oauth2/validate: {e}"))?;

        if !resp.status().is_success() {
            return Err(format!("Токен невалиден (HTTP {})", resp.status().as_u16()));
        }
        resp.json::<ValidateResponse>()
            .await
            .map_err(|e| format!("Ошибка разбора /validate: {e}"))
    }

    pub async fn refresh(&mut self) -> Result<String, String> {
        let refresh_token = self
            .tokens
            .as_ref()
            .and_then(|t| t.refresh_token.clone())
            .ok_or_else(|| "Нет refresh_token — войдите в Twitch заново.".to_string())?;

        let mut form = vec![
            ("client_id", self.client_id.as_str()),
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token.as_str()),
        ];
        if !self.client_secret.trim().is_empty() {
            form.push(("client_secret", self.client_secret.as_str()));
        }

        let resp = self
            .client
            .post(TOKEN_URL)
            .form(&form)
            .send()
            .await
            .map_err(|e| format!("Ошибка обновления токена: {e}"))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            warn!("Не удалось обновить Twitch токен ({status}): {text}");
            return Err(format!("Не удалось обновить токен ({status})"));
        }

        let body: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| format!("Невалидный JSON при refresh: {e}"))?;
        let access_token = body
            .get("access_token")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "Нет access_token при refresh".to_string())?
            .to_string();
        let new_refresh = body
            .get("refresh_token")
            .and_then(|v| v.as_str())
            .map(ToString::to_string)
            .or(Some(refresh_token));
        let expires_in = body
            .get("expires_in")
            .and_then(|v| v.as_u64())
            .unwrap_or(14400);

        if let Some(ref mut stored) = self.tokens {
            stored.access_token = access_token.clone();
            stored.refresh_token = new_refresh;
            stored.expires_at = now_unix() + expires_in;
        }
        let _ = self.save();
        info!("Twitch access_token обновлён");
        Ok(access_token)
    }

    /// Return a valid access token, refreshing automatically if near expiry.
    pub async fn ensure_access_token(&mut self) -> Result<String, String> {
        if self.tokens.is_none() {
            return Err("Не выполнена авторизация в Twitch.".to_string());
        }
        if self.is_expired() {
            return self.refresh().await;
        }
        Ok(self.tokens.as_ref().unwrap().access_token.clone())
    }
}
