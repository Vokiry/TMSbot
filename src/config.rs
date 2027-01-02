//! Strongly-typed application configuration persisted automatically in the OS user config dir.

use directories::ProjectDirs;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use tracing::warn;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum YoutubeTransportMode {
    #[default]
    Auto,
    LocalProxy,
    UserspaceTlsSplit,
    DirectOnly,
}

impl YoutubeTransportMode {
    pub fn from_index(idx: i32) -> Self {
        match idx {
            1 => Self::LocalProxy,
            2 => Self::UserspaceTlsSplit,
            3 => Self::DirectOnly,
            _ => Self::Auto,
        }
    }

    pub fn to_index(self) -> i32 {
        match self {
            Self::Auto => 0,
            Self::LocalProxy => 1,
            Self::UserspaceTlsSplit => 2,
            Self::DirectOnly => 3,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ObsConfig {
    pub host: String,
    pub port: u16,
    pub password: String,
    pub watched_source: String,
    pub auto_connect: bool,
    pub trigger_db: f32,
    pub release_db: f32,
    pub release_delay_sec: f32,
}

impl Default for ObsConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 4455,
            password: String::new(),
            watched_source: String::new(),
            auto_connect: false,
            trigger_db: -40.0,
            release_db: -45.0,
            release_delay_sec: 3.0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MediaConfig {
    /// Selected background player identifier (AUMID on Windows, bus name on Linux, or "kopuz").
    pub selected_player_id: String,
    /// Smooth fade-out/fade-in via WASAPI before pause / after resume (Windows).
    pub smooth_fade: bool,
    pub fade_duration_ms: u64,
    /// Optional explicit path to kopuzctl executable.
    pub kopuzctl_path: String,
}

impl Default for MediaConfig {
    fn default() -> Self {
        Self {
            selected_player_id: String::new(),
            smooth_fade: true,
            fade_duration_ms: 400,
            kopuzctl_path: "kopuzctl".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct NetworkConfig {
    pub youtube_transport: YoutubeTransportMode,
    pub proxy_url: String,
    pub force_ipv4: bool,
    pub cookies_browser: String,
    /// Optional path to Netscape-format `cookies.txt` (preferred on Windows / DPAPI Chrome).
    pub cookies_file: String,
}

impl Default for NetworkConfig {
    fn default() -> Self {
        Self {
            youtube_transport: YoutubeTransportMode::Auto,
            proxy_url: String::new(),
            force_ipv4: true,
            cookies_browser: String::new(),
            cookies_file: String::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TwitchConfig {
    /// Optional custom Twitch Public Client ID (empty = uses built-in public app ID).
    pub client_id: String,
    /// Optional client_secret (only for Confidential apps; leave empty for Public apps).
    pub client_secret: String,
    /// Remembered manageable reward ID created by our app for audio-only requests.
    pub managed_reward_id: String,
    /// Remembered reward ID for video-clip requests (played in OBS Browser Source `/clip`).
    pub clip_reward_id: String,
    pub enable_channel_points: bool,
    pub auto_pause_reward: bool,
    pub enable_chat_commands: bool,
    /// Chat command for free audio-only song requests bypassing Channel Points (default: `"!sr"`).
    pub sr_command: String,
    /// Chat command for free video-clip song requests bypassing Channel Points (default: `"!src"`).
    pub sr_clip_command: String,
    /// When true, only whitelisted chatters (and the broadcaster) can use `sr_command` / `sr_clip_command`.
    pub sr_whitelist_only: bool,
    /// Lowercase Twitch logins allowed to request tracks via chat commands without spending points.
    pub sr_whitelist: Vec<String>,
    pub allow_text_search: bool,
    pub announce_in_chat: bool,
    pub auto_refund_on_error: bool,
    /// When true, enables the second Channel Points reward ("with clip") and OBS Browser Source `/clip`.
    pub clip_enabled: bool,
    pub reward_title: String,
    pub reward_cost: u32,
    pub clip_reward_title: String,
    pub clip_reward_cost: u32,
    pub max_track_seconds: u64,
    pub min_track_seconds: u64,
    pub max_queue_size: usize,
    pub max_per_user: usize,
    /// When true, the viewer's currently playing track counts toward `max_per_user`.
    pub count_active_track_in_user_limit: bool,
    /// Maximum tracks per viewer inside a rolling window (`0` = disabled).
    pub max_per_user_window: usize,
    /// Rolling window duration in minutes for `max_per_user_window`.
    pub user_limit_window_minutes: u64,
    pub user_cooldown_seconds: u64,
    /// Minimum pause between any two viewer requests (`0` = disabled).
    pub global_cooldown_seconds: u64,
    /// Window in minutes during which duplicate URLs are rejected (`0` = disabled).
    pub dedup_window_minutes: u64,
    /// When true, users in `sr_whitelist` bypass queue/cooldown/window limits.
    pub whitelist_bypasses_limits: bool,
    /// When true, channel moderators bypass queue/cooldown/window limits for chat requests.
    pub mods_bypass_limits: bool,
    /// Minimum YouTube view count (`0` = disabled; does not affect VK Video / Rutube).
    pub min_youtube_views: u64,
    pub block_age_restricted: bool,
    pub block_youtube_shorts: bool,
    pub allow_youtube: bool,
    pub allow_vk_video: bool,
    pub allow_rutube: bool,
    pub allow_soundcloud: bool,
    /// Case-insensitive substrings rejected in resolved track title or uploader/channel.
    pub stop_words: Vec<String>,
    /// Lowercase Twitch logins banned from requesting music on this channel.
    pub banned_users: Vec<String>,
    pub player_volume: u8,
    /// Enable soft `dynaudnorm` loudness normalization inside `mpv`.
    pub normalize_volume: bool,
}

impl Default for TwitchConfig {
    fn default() -> Self {
        Self {
            client_id: String::new(),
            client_secret: String::new(),
            managed_reward_id: String::new(),
            clip_reward_id: String::new(),
            enable_channel_points: true,
            auto_pause_reward: true,
            enable_chat_commands: true,
            sr_command: "!sr".to_string(),
            sr_clip_command: "!src".to_string(),
            sr_whitelist_only: true,
            sr_whitelist: Vec::new(),
            allow_text_search: true,
            announce_in_chat: true,
            auto_refund_on_error: true,
            clip_enabled: false,
            reward_title: "Заказ музыки".to_string(),
            reward_cost: 500,
            clip_reward_title: "Заказ музыки с клипом".to_string(),
            clip_reward_cost: 1000,
            max_track_seconds: 360,
            min_track_seconds: 0,
            max_queue_size: 20,
            max_per_user: 2,
            count_active_track_in_user_limit: true,
            max_per_user_window: 0,
            user_limit_window_minutes: 60,
            user_cooldown_seconds: 60,
            global_cooldown_seconds: 0,
            dedup_window_minutes: 30,
            whitelist_bypasses_limits: false,
            mods_bypass_limits: true,
            min_youtube_views: 0,
            block_age_restricted: true,
            block_youtube_shorts: false,
            allow_youtube: true,
            allow_vk_video: true,
            allow_rutube: true,
            allow_soundcloud: true,
            stop_words: Vec::new(),
            banned_users: Vec::new(),
            player_volume: 85,
            normalize_volume: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub minimize_to_tray: bool,
    pub http_port: u16,
    pub obs: ObsConfig,
    pub media: MediaConfig,
    pub network: NetworkConfig,
    pub twitch: TwitchConfig,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            minimize_to_tray: true,
            http_port: crate::web::DEFAULT_HTTP_PORT,
            obs: ObsConfig::default(),
            media: MediaConfig::default(),
            network: NetworkConfig::default(),
            twitch: TwitchConfig::default(),
        }
    }
}

impl AppConfig {
    pub fn default_config_dir() -> PathBuf {
        if let Some(proj) = ProjectDirs::from("io", "vokiry", "tmsbot") {
            let new_dir = proj.config_dir().to_path_buf();
            // Seamless one-time migration from legacy `twitch-musicbot` config dir so users
            // keep their Twitch login, settings, queue, bans, and downloaded yt-dlp/deno binaries.
            if !new_dir.join("config.json").exists()
                && !new_dir.join("tokens.json").exists()
                && let Some(old_proj) = ProjectDirs::from("io", "vokiry", "twitch-musicbot")
            {
                let old_dir = old_proj.config_dir();
                if old_dir.exists() {
                    migrate_legacy_dir(old_dir, &new_dir);
                }
            }
            new_dir
        } else {
            PathBuf::from("./state")
        }
    }

    pub fn default_config_path() -> PathBuf {
        Self::default_config_dir().join("config.json")
    }

    pub fn load_or_default(path: &Path) -> Self {
        match fs::read_to_string(path) {
            Ok(raw) if !raw.trim().is_empty() => match serde_json::from_str(&raw) {
                Ok(cfg) => cfg,
                Err(err) => {
                    warn!("Invalid config at {}: {err}; using defaults", path.display());
                    Self::default()
                }
            },
            _ => Self::default(),
        }
    }

    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let body = serde_json::to_string_pretty(self)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        let tmp = path.with_extension("json.tmp");
        fs::write(&tmp, &body)?;
        if let Err(err) = fs::rename(&tmp, path) {
            let _ = fs::remove_file(&tmp);
            return Err(err);
        }
        Ok(())
    }
}

fn migrate_legacy_dir(old_dir: &Path, new_dir: &Path) {
    if fs::create_dir_all(new_dir).is_err() {
        return;
    }
    for name in [
        "config.json",
        "tokens.json",
        "queue.json",
        "banned.json",
        "paused_by_us.json",
    ] {
        let src = old_dir.join(name);
        let dst = new_dir.join(name);
        if src.exists() && !dst.exists() {
            let _ = fs::copy(&src, &dst);
        }
    }
    let old_bin = old_dir.join("bin");
    let new_bin = new_dir.join("bin");
    if old_bin.is_dir() && fs::create_dir_all(&new_bin).is_ok()
        && let Ok(entries) = fs::read_dir(&old_bin)
    {
        for entry in entries.flatten() {
            let src = entry.path();
            if src.is_file() {
                let dst = new_bin.join(entry.file_name());
                if !dst.exists() {
                    let _ = fs::copy(&src, &dst);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_defaults() {
        let dir = std::env::temp_dir().join("tmsbot_cfg_test");
        let path = dir.join("config.json");
        let _ = fs::remove_file(&path);

        let def = AppConfig::load_or_default(&path);
        assert_eq!(def.obs.port, 4455);
        assert!(def.media.smooth_fade);
        assert!(def.twitch.normalize_volume);
        assert!(def.twitch.count_active_track_in_user_limit);
        assert_eq!(def.twitch.max_per_user_window, 0);
        assert_eq!(def.twitch.user_limit_window_minutes, 60);
        assert_eq!(def.twitch.global_cooldown_seconds, 0);
        assert_eq!(def.twitch.dedup_window_minutes, 30);
        assert!(!def.twitch.whitelist_bypasses_limits);
        assert!(def.twitch.mods_bypass_limits);
        assert_eq!(def.twitch.min_track_seconds, 0);
        assert_eq!(def.twitch.min_youtube_views, 0);
        assert!(def.twitch.block_age_restricted);
        assert!(!def.twitch.block_youtube_shorts);
        assert!(def.twitch.allow_youtube);
        assert!(def.twitch.allow_vk_video);
        assert!(def.twitch.allow_rutube);
        assert!(def.twitch.allow_soundcloud);
        assert!(def.network.cookies_file.is_empty());
        assert!(def.twitch.stop_words.is_empty());
        assert!(def.twitch.banned_users.is_empty());
        assert_eq!(def.network.youtube_transport, YoutubeTransportMode::Auto);

        let mut custom = def;
        custom.obs.watched_source = "DonatePay".into();
        custom.network.proxy_url = "socks5://127.0.0.1:10808".into();
        custom.network.cookies_file = "/tmp/cookies.txt".into();
        custom.twitch.sr_command = "!free".into();
        custom.twitch.sr_clip_command = "!clip".into();
        custom.twitch.sr_whitelist_only = true;
        custom.twitch.sr_whitelist = vec!["friend_one".into(), "vip_two".into()];
        custom.twitch.clip_enabled = true;
        custom.twitch.clip_reward_title = "Клип на экран".into();
        custom.twitch.clip_reward_cost = 1500;
        custom.twitch.announce_in_chat = false;
        custom.twitch.normalize_volume = false;
        custom.twitch.count_active_track_in_user_limit = false;
        custom.twitch.max_per_user_window = 5;
        custom.twitch.user_limit_window_minutes = 90;
        custom.twitch.global_cooldown_seconds = 15;
        custom.twitch.dedup_window_minutes = 45;
        custom.twitch.whitelist_bypasses_limits = true;
        custom.twitch.mods_bypass_limits = false;
        custom.twitch.min_track_seconds = 20;
        custom.twitch.min_youtube_views = 1000;
        custom.twitch.block_age_restricted = false;
        custom.twitch.block_youtube_shorts = true;
        custom.twitch.allow_soundcloud = false;
        custom.twitch.stop_words = vec!["earrape".into()];
        custom.twitch.banned_users = vec!["troll_user".into()];
        custom.save(&path).expect("save config");

        let loaded = AppConfig::load_or_default(&path);
        assert_eq!(loaded.obs.watched_source, "DonatePay");
        assert_eq!(loaded.network.proxy_url, "socks5://127.0.0.1:10808");
        assert_eq!(loaded.network.cookies_file, "/tmp/cookies.txt");
        assert_eq!(loaded.twitch.sr_command, "!free");
        assert_eq!(loaded.twitch.sr_clip_command, "!clip");
        assert!(loaded.twitch.sr_whitelist_only);
        assert_eq!(loaded.twitch.sr_whitelist, vec!["friend_one", "vip_two"]);
        assert!(loaded.twitch.clip_enabled);
        assert_eq!(loaded.twitch.clip_reward_title, "Клип на экран");
        assert_eq!(loaded.twitch.clip_reward_cost, 1500);
        assert!(!loaded.twitch.announce_in_chat);
        assert!(!loaded.twitch.normalize_volume);
        assert!(!loaded.twitch.count_active_track_in_user_limit);
        assert_eq!(loaded.twitch.max_per_user_window, 5);
        assert_eq!(loaded.twitch.user_limit_window_minutes, 90);
        assert_eq!(loaded.twitch.global_cooldown_seconds, 15);
        assert_eq!(loaded.twitch.dedup_window_minutes, 45);
        assert!(loaded.twitch.whitelist_bypasses_limits);
        assert!(!loaded.twitch.mods_bypass_limits);
        assert_eq!(loaded.twitch.min_track_seconds, 20);
        assert_eq!(loaded.twitch.min_youtube_views, 1000);
        assert!(!loaded.twitch.block_age_restricted);
        assert!(loaded.twitch.block_youtube_shorts);
        assert!(!loaded.twitch.allow_soundcloud);
        assert_eq!(loaded.twitch.stop_words, vec!["earrape"]);
        assert_eq!(loaded.twitch.banned_users, vec!["troll_user"]);

        // Legacy minimal config deserializes with safe defaults
        let legacy_path = dir.join("legacy_config.json");
        fs::write(&legacy_path, r#"{"twitch":{"max_per_user":3}}"#).unwrap();
        let legacy = AppConfig::load_or_default(&legacy_path);
        assert_eq!(legacy.twitch.max_per_user, 3);
        assert!(legacy.twitch.count_active_track_in_user_limit);
        assert_eq!(legacy.twitch.dedup_window_minutes, 30);
        assert!(legacy.twitch.block_age_restricted);
        assert!(legacy.twitch.allow_youtube);
        assert!(legacy.network.cookies_file.is_empty());

        let _ = fs::remove_dir_all(&dir);
    }
}
