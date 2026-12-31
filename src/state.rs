//! Deterministic auto-pause state machine with hysteresis and crash-safe fail-open persistence.
//!
//! Key invariant: we ONLY resume a background player if *we* paused it (`paused_by_us == true`).
//! If the streamer manually paused their music before a viewer request arrived, we leave it paused.

use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PauseAction {
    None,
    /// Audio activity exceeded trigger threshold; pause background player if it is playing.
    PauseBackground,
    /// Audio stayed below release threshold for the configured hold duration; resume player.
    ResumeBackground,
}

#[derive(Debug, Serialize, Deserialize)]
struct PersistedFlag {
    paused_by_us: bool,
    player_id: String,
}

#[derive(Debug)]
pub struct PauseGuard {
    trigger_db: f32,
    release_db: f32,
    release_delay: Duration,
    paused_by_us: bool,
    paused_player_id: Option<String>,
    silence_since: Option<Instant>,
    #[allow(dead_code)]
    state_file: PathBuf,
}

impl PauseGuard {
    pub fn new(
        trigger_db: f32,
        release_db: f32,
        release_delay: Duration,
        state_file: PathBuf,
    ) -> Self {
        Self {
            trigger_db,
            release_db,
            release_delay,
            paused_by_us: false,
            paused_player_id: None,
            silence_since: None,
            state_file,
        }
    }

    pub fn update_thresholds(&mut self, trigger_db: f32, release_db: f32, release_delay: Duration) {
        self.trigger_db = trigger_db;
        self.release_db = release_db.min(trigger_db - 2.0);
        self.release_delay = release_delay;
    }

    #[allow(dead_code)]
    pub fn is_paused_by_us(&self) -> bool {
        self.paused_by_us
    }

    /// Return the exact player ID that we paused (if currently paused by us).
    #[allow(dead_code)]
    pub fn paused_player_id(&self) -> Option<&str> {
        self.paused_player_id.as_deref()
    }

    /// Check if a previous run crashed while holding the player paused; returns the player ID to resume.
    pub fn check_fail_open_recovery(state_file: &Path) -> Option<String> {
        let raw = fs::read_to_string(state_file).ok()?;
        let flag: PersistedFlag = serde_json::from_str(&raw).ok()?;
        let _ = fs::remove_file(state_file);
        if flag.paused_by_us {
            Some(flag.player_id)
        } else {
            None
        }
    }

    /// Feed a new peak audio sample (in dB) from the monitored request source.
    pub fn on_audio_level(&mut self, level_db: f32, now: Instant) -> PauseAction {
        if level_db >= self.trigger_db {
            self.silence_since = None;
            if !self.paused_by_us {
                return PauseAction::PauseBackground;
            }
            return PauseAction::None;
        }

        if self.paused_by_us && level_db <= self.release_db {
            let started = *self.silence_since.get_or_insert(now);
            if now.duration_since(started) >= self.release_delay {
                return PauseAction::ResumeBackground;
            }
        } else if level_db > self.release_db {
            // Still in the hysteresis dead-zone: reset silence timer so brief quiet intros don't resume.
            self.silence_since = None;
        }

        PauseAction::None
    }

    /// Mark that we confirmed the background player was actively playing and successfully paused it.
    #[allow(dead_code)]
    pub fn mark_paused(&mut self, player_id: impl Into<String>) {
        let id = player_id.into();
        self.paused_by_us = true;
        self.paused_player_id = Some(id.clone());
        self.silence_since = None;
        persist_paused_flag(&self.state_file, &id);
    }

    /// Mark that we resumed the player (or cleared ownership).
    #[allow(dead_code)]
    pub fn mark_resumed(&mut self) {
        self.paused_by_us = false;
        self.paused_player_id = None;
        self.silence_since = None;
        clear_paused_flag(&self.state_file);
    }

    /// Update in-memory pause state without modifying `paused_by_us.json`
    /// (used when `BackgroundAudioArbiter` owns the persisted flag).
    pub fn mark_paused_in_memory(&mut self) {
        self.paused_by_us = true;
        self.silence_since = None;
    }

    /// Clear in-memory pause state without modifying `paused_by_us.json`
    /// (used when `BackgroundAudioArbiter` owns the persisted flag).
    pub fn mark_resumed_in_memory(&mut self) {
        self.paused_by_us = false;
        self.paused_player_id = None;
        self.silence_since = None;
    }
}

/// Atomically persist the fail-open pause flag so a crash mid-track resumes background music on restart.
pub fn persist_paused_flag(state_file: &Path, player_id: &str) {
    if let Some(parent) = state_file.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let payload = PersistedFlag {
        paused_by_us: true,
        player_id: player_id.to_string(),
    };
    if let Ok(json) = serde_json::to_string(&payload) {
        let tmp = state_file.with_extension("json.tmp");
        if fs::write(&tmp, &json).is_ok() {
            if fs::rename(&tmp, state_file).is_err() {
                let _ = fs::write(state_file, json);
                let _ = fs::remove_file(&tmp);
            }
        } else {
            let _ = fs::write(state_file, json);
        }
    }
}

/// Remove the fail-open pause flag once background music has been resumed.
pub fn clear_paused_flag(state_file: &Path) {
    let _ = fs::remove_file(state_file);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_state(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("tmsbot_state_{name}.json"))
    }

    #[test]
    fn hysteresis_prevents_false_resume_and_respects_delay() {
        let path = temp_state("hysteresis");
        let mut guard = PauseGuard::new(-40.0, -45.0, Duration::from_secs(3), path.clone());
        let t0 = Instant::now();

        // Silence before any request -> nothing
        assert_eq!(guard.on_audio_level(-60.0, t0), PauseAction::None);

        // Request starts playing above -40 dB
        assert_eq!(
            guard.on_audio_level(-20.0, t0 + Duration::from_millis(100)),
            PauseAction::PauseBackground
        );
        guard.mark_paused("kopuz");
        assert!(guard.is_paused_by_us());

        // Brief 1-second quiet dip -> should NOT resume yet
        assert_eq!(
            guard.on_audio_level(-55.0, t0 + Duration::from_secs(1)),
            PauseAction::None
        );
        assert_eq!(
            guard.on_audio_level(-55.0, t0 + Duration::from_secs(2)),
            PauseAction::None
        );

        // Audio comes back up -> resets silence timer
        assert_eq!(
            guard.on_audio_level(-30.0, t0 + Duration::from_secs(3)),
            PauseAction::None
        );

        // Track actually finishes: 3s continuous silence below -45 dB
        assert_eq!(
            guard.on_audio_level(-60.0, t0 + Duration::from_secs(4)),
            PauseAction::None
        );
        assert_eq!(
            guard.on_audio_level(-60.0, t0 + Duration::from_secs(6)),
            PauseAction::None
        );
        assert_eq!(
            guard.on_audio_level(-60.0, t0 + Duration::from_secs(7)),
            PauseAction::ResumeBackground
        );

        guard.mark_resumed();
        assert!(!guard.is_paused_by_us());
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn manually_paused_music_is_never_resumed() {
        let path = temp_state("manual_pause");
        let mut guard = PauseGuard::new(-40.0, -45.0, Duration::from_secs(2), path.clone());
        let t0 = Instant::now();

        // Request plays, state machine asks to pause, caller sees player wasn't playing so does NOT call mark_paused().
        assert_eq!(guard.on_audio_level(-15.0, t0), PauseAction::PauseBackground);
        assert!(!guard.is_paused_by_us());

        // Silence follows -> must NOT trigger ResumeBackground!
        assert_eq!(
            guard.on_audio_level(-60.0, t0 + Duration::from_secs(5)),
            PauseAction::None
        );
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn fail_open_recovery_reads_and_clears_flag() {
        let path = temp_state("fail_open");
        let mut guard = PauseGuard::new(-40.0, -45.0, Duration::from_secs(2), path.clone());
        guard.mark_paused("spotify");
        assert_eq!(guard.paused_player_id(), Some("spotify"));

        let recovered = PauseGuard::check_fail_open_recovery(&path);
        assert_eq!(recovered.as_deref(), Some("spotify"));
        // Second check sees flag already cleared
        assert_eq!(PauseGuard::check_fail_open_recovery(&path), None);

        guard.mark_resumed();
        assert_eq!(guard.paused_player_id(), None);
    }

    #[test]
    fn standalone_fail_open_helpers_persist_and_clear() {
        let path = temp_state("standalone_flag");
        persist_paused_flag(&path, "YandexMusic.exe");
        assert_eq!(
            PauseGuard::check_fail_open_recovery(&path).as_deref(),
            Some("YandexMusic.exe")
        );
        persist_paused_flag(&path, "kopuz");
        clear_paused_flag(&path);
        assert_eq!(PauseGuard::check_fail_open_recovery(&path), None);
    }
}
