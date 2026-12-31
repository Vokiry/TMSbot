//! Centralized lease-based arbiter for pausing/resuming the streamer's background music.
//!
//! Coordinates `TwitchPlayer` and `ObsWidget` so neither source can prematurely resume music
//! while the other still needs silence, and keeps `paused_by_us.json` owned in one single place.

use crate::media::{MediaController, PlayerSession};
use crate::state::{clear_paused_flag, persist_paused_flag};
use std::collections::HashSet;
use std::future::Future;
use std::path::PathBuf;
use tokio::sync::Mutex;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AudioLease {
    TwitchPlayer,
    ObsWidget,
}

pub(crate) trait AudioOps: Send {
    fn pause_if_playing(&self, preferred_id: &str) -> impl Future<Output = Option<String>> + Send;
    fn resume(&self, player_id: &str) -> impl Future<Output = bool> + Send;
}

impl AudioOps for MediaController {
    fn pause_if_playing(&self, preferred_id: &str) -> impl Future<Output = Option<String>> + Send {
        MediaController::pause_if_playing(self, preferred_id)
    }

    fn resume(&self, player_id: &str) -> impl Future<Output = bool> + Send {
        MediaController::resume(self, player_id)
    }
}

struct ArbiterInner<T> {
    media: T,
    state_file: PathBuf,
    preferred_player_id: String,
    active_leases: HashSet<AudioLease>,
    paused_player_id: Option<String>,
}

pub struct BackgroundAudioArbiter<T = MediaController> {
    inner: Mutex<ArbiterInner<T>>,
}

impl<T: AudioOps> BackgroundAudioArbiter<T> {
    pub fn new(media: T, state_file: PathBuf, preferred_player_id: String) -> Self {
        Self {
            inner: Mutex::new(ArbiterInner {
                media,
                state_file,
                preferred_player_id,
                active_leases: HashSet::new(),
                paused_player_id: None,
            }),
        }
    }

    /// Update the preferred background player live without restarting the bot.
    pub async fn set_preferred_player(&self, player_id: String) {
        self.inner.lock().await.preferred_player_id = player_id;
    }

    /// Acquire a pause lease.
    ///
    /// Returns `true` if background audio is now held paused by us (either already held or freshly paused).
    /// Returns `false` if nothing was playing (respects manual pause and never inserts the lease).
    pub async fn acquire(&self, lease: AudioLease) -> bool {
        let mut inner = self.inner.lock().await;
        if inner.paused_player_id.is_some() {
            inner.active_leases.insert(lease);
            return true;
        }
        let preferred = inner.preferred_player_id.clone();
        if let Some(pid) = inner.media.pause_if_playing(&preferred).await {
            persist_paused_flag(&inner.state_file, &pid);
            inner.paused_player_id = Some(pid);
            inner.active_leases.insert(lease);
            true
        } else {
            false
        }
    }

    /// Release a pause lease.
    ///
    /// Resumes background audio and clears `paused_by_us.json` ONLY when the last active lease drops.
    /// Returns `true` if background audio was actually resumed.
    pub async fn release(&self, lease: AudioLease) -> bool {
        let mut inner = self.inner.lock().await;
        inner.active_leases.remove(&lease);
        if !inner.active_leases.is_empty() {
            return false;
        }
        let Some(pid) = inner.paused_player_id.take() else {
            return false;
        };
        let resumed = inner.media.resume(&pid).await;
        clear_paused_flag(&inner.state_file);
        resumed
    }

    pub async fn is_paused_by_us(&self) -> bool {
        self.inner.lock().await.paused_player_id.is_some()
    }
}

impl BackgroundAudioArbiter<MediaController> {
    pub async fn list_players(&self) -> Vec<PlayerSession> {
        self.inner.lock().await.media.list_players().await
    }

    pub async fn update_settings(
        &self,
        kopuz_path: String,
        smooth_fade: bool,
        fade_duration_ms: u64,
    ) {
        self.inner
            .lock()
            .await
            .media
            .update_settings(kopuz_path, smooth_fade, fade_duration_ms);
    }

    pub async fn pause_if_playing_raw(&self, preferred_id: &str) -> Option<String> {
        self.inner
            .lock()
            .await
            .media
            .pause_if_playing(preferred_id)
            .await
    }

    pub async fn resume_raw(&self, player_id: &str) -> bool {
        self.inner.lock().await.media.resume(player_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::PauseGuard;
    use std::fs;
    use std::sync::{Arc, Mutex as StdMutex};

    #[derive(Clone, Default)]
    struct MockAudio {
        is_playing: Arc<StdMutex<bool>>,
        pause_calls: Arc<StdMutex<Vec<String>>>,
        resume_calls: Arc<StdMutex<Vec<String>>>,
    }

    impl AudioOps for MockAudio {
        async fn pause_if_playing(&self, preferred_id: &str) -> Option<String> {
            self.pause_calls.lock().unwrap().push(preferred_id.to_string());
            let mut playing = self.is_playing.lock().unwrap();
            if *playing {
                *playing = false;
                let id = if preferred_id.is_empty() {
                    "spotify".to_string()
                } else {
                    preferred_id.to_string()
                };
                Some(id)
            } else {
                None
            }
        }

        async fn resume(&self, player_id: &str) -> bool {
            self.resume_calls.lock().unwrap().push(player_id.to_string());
            *self.is_playing.lock().unwrap() = true;
            true
        }
    }

    fn temp_state_file(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("tmsbot_arbiter_{name}.json"))
    }

    #[tokio::test]
    async fn lease_transitions_pause_once_and_resume_only_on_last_release() {
        let state_file = temp_state_file("transitions");
        let _ = fs::remove_file(&state_file);
        let mock = MockAudio {
            is_playing: Arc::new(StdMutex::new(true)),
            ..Default::default()
        };
        let arbiter = BackgroundAudioArbiter::new(mock.clone(), state_file.clone(), "kopuz".into());

        // 0 -> 1: pauses once and writes fail-open state file
        assert!(arbiter.acquire(AudioLease::TwitchPlayer).await);
        assert!(arbiter.is_paused_by_us().await);
        assert_eq!(mock.pause_calls.lock().unwrap().as_slice(), &["kopuz"]);
        assert!(state_file.exists());

        // 1 -> 2: does NOT pause again
        assert!(arbiter.acquire(AudioLease::ObsWidget).await);
        assert!(arbiter.is_paused_by_us().await);
        assert_eq!(mock.pause_calls.lock().unwrap().len(), 1);

        // 2 -> 1: does NOT resume yet and preserves state file
        assert!(!arbiter.release(AudioLease::ObsWidget).await);
        assert!(arbiter.is_paused_by_us().await);
        assert!(mock.resume_calls.lock().unwrap().is_empty());
        assert!(state_file.exists());

        // 1 -> 0: resumes exactly once and removes state file
        assert!(arbiter.release(AudioLease::TwitchPlayer).await);
        assert!(!arbiter.is_paused_by_us().await);
        assert_eq!(mock.resume_calls.lock().unwrap().as_slice(), &["kopuz"]);
        assert!(!state_file.exists());
    }

    #[tokio::test]
    async fn manual_pause_never_acquires_lease_or_resumes() {
        let state_file = temp_state_file("manual");
        let _ = fs::remove_file(&state_file);
        let mock = MockAudio {
            is_playing: Arc::new(StdMutex::new(false)),
            ..Default::default()
        };
        let arbiter = BackgroundAudioArbiter::new(mock.clone(), state_file.clone(), "vlc".into());

        assert!(!arbiter.acquire(AudioLease::ObsWidget).await);
        assert!(!arbiter.is_paused_by_us().await);
        assert!(!state_file.exists());
        assert!(!arbiter.release(AudioLease::ObsWidget).await);
        assert!(mock.resume_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn set_preferred_player_takes_effect_live() {
        let state_file = temp_state_file("preferred");
        let _ = fs::remove_file(&state_file);
        let mock = MockAudio {
            is_playing: Arc::new(StdMutex::new(true)),
            ..Default::default()
        };
        let arbiter = BackgroundAudioArbiter::new(mock.clone(), state_file.clone(), "kopuz".into());

        arbiter.set_preferred_player("spotify".into()).await;
        assert!(arbiter.acquire(AudioLease::TwitchPlayer).await);
        assert_eq!(mock.pause_calls.lock().unwrap().as_slice(), &["spotify"]);
        assert_eq!(
            PauseGuard::check_fail_open_recovery(&state_file).as_deref(),
            Some("spotify")
        );
        assert!(arbiter.release(AudioLease::TwitchPlayer).await);
        assert_eq!(mock.resume_calls.lock().unwrap().as_slice(), &["spotify"]);
    }
}
