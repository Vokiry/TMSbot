//! Twitch OAuth 2.0 Authorization Code + PKCE (`S256`) for Public Clients.
//!
//! Zero `client_secret`, zero manual 8-character codes: clicking "Войти через Twitch" opens
//! the browser, Twitch redirects back to `http://localhost:17455/auth/callback`, and the app
//! exchanges the code + PKCE verifier for a renewable access + refresh token pair.
//!
//! Security & spec compliance:
//! - Atomic `tokens.json` writes via `.tmp` + `rename` with `0600` permissions on Unix
//! - Stores actual granted `scopes` and `client_id` from `/oauth2/validate`
//! - Never sends `client_secret` for the built-in Public Client
//! - Supports startup + hourly `/oauth2/validate` and `POST /oauth2/revoke` on logout

use base64::Engine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{info, warn};
use url::Url;

/// Built-in Public Application Client ID (Redirect URI: `http://localhost:17455/auth/callback`).
pub const DEFAULT_PUBLIC_CLIENT_ID: &str = "dwascffx4ksq9k5eano539zk0zlq6d";

const AUTHORIZE_URL: &str = "https://id.twitch.tv/oauth2/authorize";
const TOKEN_URL: &str = "https://id.twitch.tv/oauth2/token";
const VALIDATE_URL: &str = "https://id.twitch.tv/oauth2/validate";
const REVOKE_URL: &str = "https://id.twitch.tv/oauth2/revoke";

/// `channel:manage:redemptions` includes full read + create/update/delete + fulfill/refund rights.
pub const DEFAULT_SCOPES: &str = "channel:manage:redemptions user:read:chat user:write:chat";

/// Resolve the active Client ID: custom override if non-empty, otherwise built-in Public Client ID.
pub fn effective_client_id(custom: &str) -> String {
    let trimmed = custom.trim();
    if trimmed.is_empty() {
        DEFAULT_PUBLIC_CLIENT_ID.to_string()
    } else {
        trimmed.to_string()
    }
}

#[derive(Debug, Clone)]
pub struct PkceAuthSession {
    pub client_id: String,
    pub state: String,
    pub code_verifier: String,
    pub code_challenge: String,
    pub redirect_uri: String,
}

impl PkceAuthSession {
    pub fn generate(client_id: impl Into<String>, port: u16) -> Result<Self, String> {
        let mut verifier_bytes = [0u8; 32];
        let mut state_bytes = [0u8; 16];
        getrandom::fill(&mut verifier_bytes)
            .map_err(|e| format!("Ошибка генерации PKCE verifier: {e}"))?;
        getrandom::fill(&mut state_bytes)
            .map_err(|e| format!("Ошибка генерации OAuth state: {e}"))?;

        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let code_verifier = b64.encode(verifier_bytes);
        let state = b64.encode(state_bytes);
        let code_challenge = compute_pkce_s256_challenge(&code_verifier);
        let redirect_uri = format!("http://localhost:{port}/auth/callback");

        Ok(Self {
            client_id: client_id.into(),
            state,
            code_verifier,
            code_challenge,
            redirect_uri,
        })
    }

    pub fn authorize_url(&self) -> String {
        let mut url = Url::parse(AUTHORIZE_URL).expect("static authorize URL is valid");
        url.query_pairs_mut()
            .append_pair("client_id", &self.client_id)
            .append_pair("redirect_uri", &self.redirect_uri)
            .append_pair("response_type", "code")
            .append_pair("scope", DEFAULT_SCOPES)
            .append_pair("state", &self.state)
            .append_pair("code_challenge", &self.code_challenge)
            .append_pair("code_challenge_method", "S256");
        url.into()
    }
}

/// RFC 7636 S256: `BASE64URL-ENCODE(SHA256(ASCII(code_verifier)))`.
pub fn compute_pkce_s256_challenge(verifier: &str) -> String {
    let hash = Sha256::digest(verifier.as_bytes());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(hash)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredTokens {
    #[serde(default)]
    pub client_id: String,
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_at: u64,
    pub user_id: String,
    pub login: String,
    #[serde(default)]
    pub scopes: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ValidateResponse {
    pub client_id: String,
    pub user_id: String,
    pub login: String,
    #[serde(default)]
    pub scopes: Option<Vec<String>>,
    #[serde(default)]
    pub expires_in: u64,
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
    token_path: PathBuf,
    tokens: Option<StoredTokens>,
}

impl TwitchAuth {
    pub fn new(
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        token_path: PathBuf,
    ) -> Self {
        let cid = effective_client_id(&client_id.into());
        let client = reqwest::Client::builder()
            .no_proxy() // Twitch OAuth works directly in RU; never route through media split-proxy
            .timeout(Duration::from_secs(20))
            .build()
            .unwrap_or_default();

        let mut this = Self {
            client,
            client_id: cid,
            client_secret: client_secret.into(),
            token_path,
            tokens: None,
        };
        this.load();
        this
    }

    /// Never send `client_secret` for the built-in Public Client even if an old config still has one.
    fn confidential_secret(&self) -> Option<&str> {
        if self.client_id.eq_ignore_ascii_case(DEFAULT_PUBLIC_CLIENT_ID) {
            return None;
        }
        let s = self.client_secret.trim();
        (!s.is_empty()).then_some(s)
    }

    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Update configured Twitch client credentials in-place without replacing the shared instance.
    pub fn set_client_credentials(
        &mut self,
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
    ) {
        self.client_id = effective_client_id(&client_id.into());
        self.client_secret = client_secret.into();
    }

    pub fn stored(&self) -> Option<&StoredTokens> {
        self.tokens.as_ref()
    }

    /// True if stored tokens belong to the currently configured `client_id` (or legacy file without one).
    pub fn has_matching_client(&self) -> bool {
        self.tokens.as_ref().is_some_and(|t| {
            t.client_id.is_empty() || t.client_id.eq_ignore_ascii_case(&self.client_id)
        })
    }

    pub fn load(&mut self) -> bool {
        let Ok(raw) = fs::read_to_string(&self.token_path) else {
            return false;
        };
        let Ok(parsed) = serde_json::from_str::<StoredTokens>(&raw) else {
            return false;
        };
        if parsed.access_token.is_empty() || parsed.user_id.is_empty() {
            return false;
        }
        self.tokens = Some(parsed);
        true
    }

    /// Atomically persist tokens (`.tmp` + `0600` permissions on Unix + rename) so a crash
    /// during token refresh never corrupts or loses the single-use `refresh_token`.
    pub fn save(&self) -> std::io::Result<()> {
        let Some(ref tokens) = self.tokens else {
            return Ok(());
        };
        if let Some(parent) = self.token_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let body = serde_json::to_string_pretty(tokens)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        let tmp_path = self.token_path.with_extension("json.tmp");
        fs::write(&tmp_path, body)?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
        }

        fs::rename(&tmp_path, &self.token_path)
    }

    pub fn clear(&mut self) {
        self.tokens = None;
        let _ = fs::remove_file(&self.token_path);
    }

    /// Revoke the active access token on Twitch (`POST /oauth2/revoke`) and clear local storage.
    pub async fn revoke_and_clear(&mut self) {
        if let Some(ref stored) = self.tokens {
            let cid = if stored.client_id.is_empty() {
                self.client_id.as_str()
            } else {
                stored.client_id.as_str()
            };
            match self
                .client
                .post(REVOKE_URL)
                .form(&[("client_id", cid), ("token", stored.access_token.as_str())])
                .timeout(Duration::from_secs(10))
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    info!("Twitch OAuth токен отозван через /oauth2/revoke");
                }
                Ok(resp) => {
                    warn!("Twitch /oauth2/revoke вернул HTTP {}", resp.status().as_u16());
                }
                Err(err) => {
                    warn!("Не удалось отозвать Twitch токен (продолжаю локальный выход): {err}");
                }
            }
        }
        self.clear();
    }

    pub fn is_expired(&self) -> bool {
        let Some(ref t) = self.tokens else {
            return true;
        };
        now_unix().saturating_add(120) >= t.expires_at
    }

    /// Exchange the OAuth authorization `code` + PKCE `code_verifier` for tokens.
    pub async fn exchange_pkce_code(
        &mut self,
        session: &PkceAuthSession,
        code: &str,
    ) -> Result<StoredTokens, String> {
        let mut form = vec![
            ("client_id", self.client_id.as_str()),
            ("code", code),
            ("code_verifier", session.code_verifier.as_str()),
            ("grant_type", "authorization_code"),
            ("redirect_uri", session.redirect_uri.as_str()),
        ];
        if let Some(secret) = self.confidential_secret() {
            form.push(("client_secret", secret));
        }

        let resp = self
            .client
            .post(TOKEN_URL)
            .form(&form)
            .send()
            .await
            .map_err(|e| format!("Ошибка обмена кода OAuth: {e}"))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("Twitch отклонил обмен кода ({status}): {text}"));
        }

        let body: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| format!("Невалидный JSON токена: {e}"))?;
        let access_token = body
            .get("access_token")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "В ответе Twitch нет access_token".to_string())?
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
        let granted_scopes = info
            .scopes
            .clone()
            .unwrap_or_default()
            .join(" ");
        let actual_expires_in = if info.expires_in > 0 {
            info.expires_in
        } else {
            expires_in
        };

        let stored = StoredTokens {
            client_id: info.client_id,
            access_token,
            refresh_token,
            expires_at: now_unix().saturating_add(actual_expires_in),
            user_id: info.user_id,
            login: info.login,
            scopes: granted_scopes,
        };
        self.tokens = Some(stored.clone());
        let _ = self.save();
        info!(
            "Авторизован Twitch аккаунт (PKCE): {} ({})",
            stored.login, stored.user_id
        );
        Ok(stored)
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
        if let Some(secret) = self.confidential_secret() {
            form.push(("client_secret", secret));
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
            return Err(format!("Не удалось обновить токен ({status}) — войдите заново."));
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
        let new_scopes = body
            .get("scope")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|x| x.as_str())
                    .collect::<Vec<_>>()
                    .join(" ")
            });

        if let Some(ref mut stored) = self.tokens {
            stored.client_id = self.client_id.clone();
            stored.access_token = access_token.clone();
            stored.refresh_token = new_refresh;
            stored.expires_at = now_unix().saturating_add(expires_in);
            if let Some(sc) = new_scopes
                && !sc.is_empty()
            {
                stored.scopes = sc;
            }
        }
        if let Err(err) = self.save() {
            warn!("Не удалось сохранить обновлённый Twitch токен: {err}");
        }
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

    /// Validate the current token against Twitch `/oauth2/validate` (called on startup and
    /// hourly per Twitch OAuth guidelines), refreshing automatically if expired/revoked and
    /// verifying `client_id` + required Channel Points scope.
    pub async fn validate_session(&mut self, require_redemptions: bool) -> Result<String, String> {
        let mut token = self.ensure_access_token().await?;
        let info = match self.validate_token(&token).await {
            Ok(i) => i,
            Err(_) => {
                token = self.refresh().await?;
                self.validate_token(&token).await?
            }
        };

        if !info.client_id.eq_ignore_ascii_case(&self.client_id) {
            return Err(
                "Сохранённый токен выдан другому Twitch Client ID — нажмите «Выйти» и войдите через Twitch заново."
                    .to_string(),
            );
        }

        let granted_scopes = info.scopes.clone().unwrap_or_default();
        if require_redemptions
            && !granted_scopes
                .iter()
                .any(|s| s == "channel:manage:redemptions")
        {
            return Err(
                "У токена нет права channel:manage:redemptions — нажмите «Выйти» и войдите через Twitch заново."
                    .to_string(),
            );
        }

        // Sync validated metadata (real scopes, expiry, client_id) back to disk
        if let Some(ref mut stored) = self.tokens {
            stored.client_id = info.client_id;
            stored.user_id = info.user_id;
            stored.login = info.login;
            if !granted_scopes.is_empty() {
                stored.scopes = granted_scopes.join(" ");
            }
            if info.expires_in > 0 {
                stored.expires_at = now_unix().saturating_add(info.expires_in);
            }
            let _ = self.save();
        }

        Ok(token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pkce_s256_matches_rfc7636_test_vector() {
        // RFC 7636 Appendix B test vector
        let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        let expected = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
        assert_eq!(compute_pkce_s256_challenge(verifier), expected);
    }

    #[test]
    fn effective_client_id_falls_back_to_builtin_public_id() {
        assert_eq!(effective_client_id(""), DEFAULT_PUBLIC_CLIENT_ID);
        assert_eq!(effective_client_id("   "), DEFAULT_PUBLIC_CLIENT_ID);
        assert_eq!(effective_client_id("custom123"), "custom123");
    }

    #[test]
    fn pkce_session_builds_valid_localhost_authorize_url() {
        let sess = PkceAuthSession::generate(DEFAULT_PUBLIC_CLIENT_ID, 17455).unwrap();
        let url = sess.authorize_url();
        assert!(url.starts_with("https://id.twitch.tv/oauth2/authorize?"));
        assert!(url.contains("redirect_uri=http%3A%2F%2Flocalhost%3A17455%2Fauth%2Fcallback"));
        assert!(url.contains("code_challenge_method=S256"));
        assert!(url.contains("response_type=code"));
        assert!(url.contains("channel%3Amanage%3Aredemptions"));
        assert!(!url.contains("channel%3Aread%3Aredemptions"));
    }

    #[test]
    fn builtin_public_client_never_sends_client_secret() {
        let path = std::env::temp_dir().join("tms_test_public_secret.json");
        let _ = fs::remove_file(&path);
        let auth = TwitchAuth::new("", "stale-secret-from-old-config", path.clone());
        assert_eq!(auth.confidential_secret(), None);

        let custom = TwitchAuth::new("custom_cid", "my_secret", path);
        assert_eq!(custom.confidential_secret(), Some("my_secret"));
    }

    #[test]
    fn set_client_credentials_updates_client_id_and_matching_check() {
        let dir = std::env::temp_dir().join(format!("tms_creds_test_{}", std::process::id()));
        let path = dir.join("tokens.json");
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let mut auth = TwitchAuth::new("", "", path);
        auth.tokens = Some(StoredTokens {
            client_id: DEFAULT_PUBLIC_CLIENT_ID.to_string(),
            access_token: "acc".into(),
            refresh_token: Some("ref".into()),
            expires_at: 9_999_999_999,
            user_id: "1".into(),
            login: "tester".into(),
            scopes: "channel:manage:redemptions".into(),
        });
        assert_eq!(auth.client_id(), DEFAULT_PUBLIC_CLIENT_ID);
        assert!(auth.has_matching_client());

        auth.set_client_credentials("custom_app_id", "secret");
        assert_eq!(auth.client_id(), "custom_app_id");
        assert!(!auth.has_matching_client());

        auth.set_client_credentials("", "");
        assert_eq!(auth.client_id(), DEFAULT_PUBLIC_CLIENT_ID);
        assert!(auth.has_matching_client());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn atomic_save_and_legacy_token_load_roundtrip() {
        let dir = std::env::temp_dir().join(format!("tms_auth_test_{}", std::process::id()));
        let path = dir.join("tokens.json");
        let _ = fs::remove_dir_all(&dir);

        // Legacy file without client_id field must still load cleanly
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            &path,
            r#"{"access_token":"acc1","refresh_token":"ref1","expires_at":9999999999,"user_id":"42","login":"streamer","scopes":"channel:manage:redemptions"}"#,
        )
        .unwrap();

        let mut auth = TwitchAuth::new("", "", path.clone());
        assert!(auth.stored().is_some());
        assert!(auth.has_matching_client());
        assert_eq!(auth.stored().unwrap().login, "streamer");

        // Atomic save writes clean JSON and leaves no .tmp file behind
        auth.tokens.as_mut().unwrap().client_id = DEFAULT_PUBLIC_CLIENT_ID.to_string();
        auth.save().unwrap();
        assert!(!path.with_extension("json.tmp").exists());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        let _ = fs::remove_dir_all(&dir);
    }
}
