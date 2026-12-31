//! Unified background music controller with strict blacklist protection against OBS/self-pausing.

pub mod arbiter;
pub mod kopuz;
#[cfg(target_os = "linux")]
pub mod linux_mpris;
#[cfg(windows)]
pub mod win_smtc;
#[cfg(windows)]
pub mod win_wasapi;

use std::time::Duration;
use tracing::{info, warn};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlayerBackend {
    Kopuz,
    #[cfg(windows)]
    WindowsSmtc,
    #[cfg(target_os = "linux")]
    LinuxMpris,
}

#[derive(Debug, Clone)]
pub struct PlayerSession {
    pub id: String,
    pub display_name: String,
    pub is_playing: bool,
    pub backend: PlayerBackend,
}

impl PlayerSession {
    pub fn ui_label(&self) -> String {
        if self.is_playing {
            format!("{} (играет)", self.display_name)
        } else {
            self.display_name.clone()
        }
    }
}

/// Applications that must NEVER be paused by our bot (OBS Browser Sources & our own player).
pub fn is_blacklisted_app(app_id: &str) -> bool {
    let lower = app_id.to_ascii_lowercase();
    const BLOCKED: &[&str] = &[
        "obs-browser-page",
        "obs64",
        "obs32",
        "obs.exe",
        "obs-studio",
        "tmsbot",
        "twitch-musicbot",
        "mpv",
    ];
    BLOCKED.iter().any(|needle| lower.contains(needle))
}

/// Clean up raw OS identifiers (like Windows AUMID or MPRIS bus names) for human-friendly UI labels.
pub fn friendly_app_name(raw_id: &str) -> String {
    let lower = raw_id.to_ascii_lowercase();
    if lower.contains("kopuz") {
        return "Kopuz".to_string();
    }
    if lower.contains("spotify") {
        return "Spotify".to_string();
    }
    if lower.contains("yandex") {
        return "Яндекс Музыка".to_string();
    }
    if lower.contains("aimp") {
        return "AIMP".to_string();
    }
    if lower.contains("foobar") {
        return "Foobar2000".to_string();
    }
    if lower.contains("vlc") {
        return "VLC".to_string();
    }
    if lower.contains("chrome") || lower.contains("chromium") {
        return "Chrome / Chromium".to_string();
    }
    if lower.contains("firefox") {
        return "Firefox".to_string();
    }
    if lower.contains("msedge") || lower.contains("edge") {
        return "Microsoft Edge".to_string();
    }

    // Fallback: strip MPRIS prefix or .exe suffix
    let trimmed = raw_id
        .strip_prefix("org.mpris.MediaPlayer2.")
        .unwrap_or(raw_id)
        .split('!')
        .next_back()
        .unwrap_or(raw_id)
        .trim_end_matches(".exe");
    trimmed.to_string()
}

pub struct MediaController {
    kopuz_path: String,
    smooth_fade: bool,
    fade_duration: Duration,
}

impl MediaController {
    pub fn new(kopuz_path: impl Into<String>, smooth_fade: bool, fade_duration_ms: u64) -> Self {
        Self {
            kopuz_path: kopuz_path.into(),
            smooth_fade,
            fade_duration: Duration::from_millis(fade_duration_ms),
        }
    }

    pub fn update_settings(
        &mut self,
        kopuz_path: impl Into<String>,
        smooth_fade: bool,
        fade_duration_ms: u64,
    ) {
        self.kopuz_path = kopuz_path.into();
        self.smooth_fade = smooth_fade;
        self.fade_duration = Duration::from_millis(fade_duration_ms);
    }

    /// List all controllable background music sessions currently visible on this OS.
    pub async fn list_players(&self) -> Vec<PlayerSession> {
        let mut sessions = Vec::new();

        if let Some(is_playing) = kopuz::probe_status(&self.kopuz_path).await {
            sessions.push(PlayerSession {
                id: "kopuz".to_string(),
                display_name: "Kopuz (нативный)".to_string(),
                is_playing,
                backend: PlayerBackend::Kopuz,
            });
        }

        #[cfg(windows)]
        {
            match win_smtc::list_sessions().await {
                Ok(mut smtc_list) => sessions.append(&mut smtc_list),
                Err(e) => warn!("SMTC session enumeration failed: {e}"),
            }
        }

        #[cfg(target_os = "linux")]
        {
            match linux_mpris::list_sessions().await {
                Ok(mut mpris_list) => sessions.append(&mut mpris_list),
                Err(e) => warn!("MPRIS session enumeration failed: {e}"),
            }
        }

        sessions
    }

    /// Pause the target player ONLY if it is currently playing.
    /// Returns `Some(actual_player_id)` if we paused a playing player, or `None` if nothing was playing.
    pub async fn pause_if_playing(&self, preferred_id: &str) -> Option<String> {
        let sessions = self.list_players().await;
        let target = select_target_session(&sessions, preferred_id)?;

        if !target.is_playing {
            info!(
                "Плеер '{}' не играет — пауза не требуется (уважаем ручную паузу)",
                target.display_name
            );
            return None;
        }

        info!("Ставлю на паузу фоновый плеер: {}", target.display_name);

        #[cfg(windows)]
        let saved_vol = if self.smooth_fade {
            win_wasapi::fade_out(&target.id, self.fade_duration).await
        } else {
            None
        };

        let ok = match target.backend {
            PlayerBackend::Kopuz => kopuz::pause(&self.kopuz_path).await,
            #[cfg(windows)]
            PlayerBackend::WindowsSmtc => win_smtc::pause(&target.id).await,
            #[cfg(target_os = "linux")]
            PlayerBackend::LinuxMpris => linux_mpris::pause(&target.id).await,
        };

        #[cfg(windows)]
        if let Some(orig) = saved_vol {
            // Allow the background player's audio decoder to settle into paused state before
            // restoring the mixer slider so no brief audible pop leaks through.
            if ok {
                tokio::time::sleep(Duration::from_millis(60)).await;
            }
            win_wasapi::set_volume(&target.id, orig).await;
        }

        if ok {
            Some(target.id.clone())
        } else {
            warn!("Не удалось поставить плеер '{}' на паузу", target.display_name);
            None
        }
    }

    /// Resume the player that we previously paused.
    pub async fn resume(&self, player_id: &str) -> bool {
        let sessions = self.list_players().await;
        let Some(target) = select_target_session(&sessions, player_id) else {
            warn!("Плеер '{player_id}' не найден при попытке возобновления");
            return false;
        };

        info!("Возобновляю фоновый плеер: {}", target.display_name);

        #[cfg(windows)]
        let orig_vol = if self.smooth_fade {
            win_wasapi::prepare_fade_in(&target.id).await
        } else {
            None
        };

        let ok = match target.backend {
            PlayerBackend::Kopuz => kopuz::play(&self.kopuz_path).await,
            #[cfg(windows)]
            PlayerBackend::WindowsSmtc => win_smtc::play(&target.id).await,
            #[cfg(target_os = "linux")]
            PlayerBackend::LinuxMpris => linux_mpris::play(&target.id).await,
        };

        #[cfg(windows)]
        if let Some(orig) = orig_vol {
            win_wasapi::fade_in(&target.id, orig, self.fade_duration).await;
        }

        ok
    }
}

fn select_target_session<'a>(
    sessions: &'a [PlayerSession],
    preferred_id: &str,
) -> Option<&'a PlayerSession> {
    if !preferred_id.is_empty() {
        if let Some(exact) = sessions.iter().find(|s| s.id == preferred_id) {
            return Some(exact);
        }
        let pref_lower = preferred_id.to_ascii_lowercase();
        if let Some(partial) = sessions
            .iter()
            .find(|s| s.id.to_ascii_lowercase().contains(&pref_lower))
        {
            return Some(partial);
        }
    }
    // Auto mode: prefer an actively playing non-blacklisted session, else first available.
    sessions
        .iter()
        .find(|s| s.is_playing)
        .or_else(|| sessions.first())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blacklist_blocks_obs_and_mpv_but_allows_music_players() {
        assert!(is_blacklisted_app("obs-browser-page.exe"));
        assert!(is_blacklisted_app("C:\\Program Files\\obs-studio\\bin\\64bit\\obs64.exe"));
        assert!(is_blacklisted_app("mpv.exe"));
        assert!(is_blacklisted_app("org.mpris.MediaPlayer2.mpv"));
        assert!(is_blacklisted_app("TMSbot.exe"));
        assert!(is_blacklisted_app("tmsbot"));

        assert!(!is_blacklisted_app("SpotifyAB.SpotifyMusic_zpdnekdrzrea0!Spotify"));
        assert!(!is_blacklisted_app("YandexMusic.exe"));
        assert!(!is_blacklisted_app("kopuz"));
        assert!(!is_blacklisted_app("AIMP.exe"));
    }

    #[test]
    fn friendly_names_clean_up_raw_ids() {
        assert_eq!(
            friendly_app_name("SpotifyAB.SpotifyMusic_zpdnekdrzrea0!Spotify"),
            "Spotify"
        );
        assert_eq!(friendly_app_name("org.mpris.MediaPlayer2.vlc"), "VLC");
        assert_eq!(friendly_app_name("YandexMusic.exe"), "Яндекс Музыка");
    }
}
