//! Targeted Windows System Media Transport Controls (SMTC) via official `windows` crate.
//!
//! Unlike naive `GetCurrentSession()` scripts, this enumerates *all* active SMTC sessions via
//! `GetSessions()`, filters out OBS Browser Sources (`obs-browser-page.exe`) and our own `mpv`,
//! checks `PlaybackStatus == Playing`, and awaits the async WinRT Pause/Play operation properly.

use crate::media::{friendly_app_name, is_blacklisted_app, PlayerBackend, PlayerSession};
use windows::Media::Control::{
    GlobalSystemMediaTransportControlsSessionManager,
    GlobalSystemMediaTransportControlsSessionPlaybackStatus,
};

pub async fn list_sessions() -> Result<Vec<PlayerSession>, String> {
    tokio::task::spawn_blocking(list_sessions_blocking)
        .await
        .map_err(|e| format!("SMTC task join error: {e}"))?
}

fn list_sessions_blocking() -> Result<Vec<PlayerSession>, String> {
    let mgr = GlobalSystemMediaTransportControlsSessionManager::RequestAsync()
        .map_err(|e| format!("RequestAsync error: {e}"))?
        .join()
        .map_err(|e| format!("SMTC manager init error: {e}"))?;

    let sessions = mgr
        .GetSessions()
        .map_err(|e| format!("GetSessions error: {e}"))?;

    let mut out = Vec::new();
    let count = sessions.Size().unwrap_or(0);
    for idx in 0..count {
        let Ok(session) = sessions.GetAt(idx) else {
            continue;
        };
        let Ok(raw_id) = session.SourceAppUserModelId() else {
            continue;
        };
        let id = String::from_utf16_lossy(raw_id.as_wide());
        if is_blacklisted_app(&id) {
            continue;
        }
        let is_playing = session
            .GetPlaybackInfo()
            .and_then(|info| info.PlaybackStatus())
            .is_ok_and(|st| st == GlobalSystemMediaTransportControlsSessionPlaybackStatus::Playing);

        out.push(PlayerSession {
            display_name: friendly_app_name(&id),
            id,
            is_playing,
            backend: PlayerBackend::WindowsSmtc,
        });
    }
    Ok(out)
}

pub async fn pause(target_id: &str) -> bool {
    let id = target_id.to_string();
    tokio::task::spawn_blocking(move || control_session_blocking(&id, true))
        .await
        .unwrap_or(false)
}

pub async fn play(target_id: &str) -> bool {
    let id = target_id.to_string();
    tokio::task::spawn_blocking(move || control_session_blocking(&id, false))
        .await
        .unwrap_or(false)
}

fn control_session_blocking(target_id: &str, do_pause: bool) -> bool {
    let Ok(op) = GlobalSystemMediaTransportControlsSessionManager::RequestAsync() else {
        return false;
    };
    let Ok(mgr) = op.join() else {
        return false;
    };
    let Ok(sessions) = mgr.GetSessions() else {
        return false;
    };

    let target_lower = target_id.to_ascii_lowercase();
    let count = sessions.Size().unwrap_or(0);
    for idx in 0..count {
        let Ok(session) = sessions.GetAt(idx) else {
            continue;
        };
        let Ok(raw_id) = session.SourceAppUserModelId() else {
            continue;
        };
        let id = String::from_utf16_lossy(raw_id.as_wide());
        if is_blacklisted_app(&id) {
            continue;
        }
        if id == target_id || id.to_ascii_lowercase().contains(&target_lower) {
            let res = if do_pause {
                session.TryPauseAsync().and_then(|a| a.join())
            } else {
                session.TryPlayAsync().and_then(|a| a.join())
            };
            return res.unwrap_or(false);
        }
    }
    false
}
