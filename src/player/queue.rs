//! Thread-safe request queue with per-user limits, cooldowns, 30-min deduplication,
//! per-item removal (for refunds), persistent ban list, and disk persistence.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

pub const DEDUP_WINDOW_SECONDS: u64 = 1800; // 30 minutes
pub const MAX_HISTORY_ITEMS: usize = 40;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HistoryEntry {
    pub title: String,
    pub url: String,
    pub duration_seconds: Option<u64>,
    pub provider: String,
    pub requester_name: String,
    #[serde(default)]
    pub with_clip: bool,
    pub played_at: u64,
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct QueueLimits {
    pub max_queue_size: usize,
    pub max_per_user: usize,
    pub count_active_track_in_user_limit: bool,
    pub max_per_user_window: usize,
    pub user_limit_window_seconds: u64,
    pub user_cooldown_seconds: u64,
    pub global_cooldown_seconds: u64,
    pub dedup_window_seconds: u64,
    pub min_track_seconds: u64,
    pub max_track_seconds: u64,
}

impl Default for QueueLimits {
    fn default() -> Self {
        Self {
            max_queue_size: 20,
            max_per_user: 2,
            count_active_track_in_user_limit: true,
            max_per_user_window: 0,
            user_limit_window_seconds: 3600,
            user_cooldown_seconds: 60,
            global_cooldown_seconds: 0,
            dedup_window_seconds: DEDUP_WINDOW_SECONDS,
            min_track_seconds: 0,
            max_track_seconds: 360,
        }
    }
}

impl QueueLimits {
    pub fn from_twitch_config(tc: &crate::config::TwitchConfig) -> Self {
        Self {
            max_queue_size: tc.max_queue_size,
            max_per_user: tc.max_per_user,
            count_active_track_in_user_limit: tc.count_active_track_in_user_limit,
            max_per_user_window: tc.max_per_user_window,
            user_limit_window_seconds: tc.user_limit_window_minutes.saturating_mul(60),
            user_cooldown_seconds: tc.user_cooldown_seconds,
            global_cooldown_seconds: tc.global_cooldown_seconds,
            dedup_window_seconds: tc.dedup_window_minutes.saturating_mul(60),
            min_track_seconds: tc.min_track_seconds,
            max_track_seconds: tc.max_track_seconds,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedTrack {
    pub title: String,
    pub url: String,
    pub duration_seconds: Option<u64>,
    pub provider: String,
    pub requires_proxy: bool,
    pub requester_id: String,
    pub requester_name: String,
    pub redemption_id: String,
    pub reward_id: String,
    pub redeemed_at: u64,
    /// When true, play video + audio in OBS Browser Source `/clip`; otherwise audio-only via `mpv`.
    #[serde(default)]
    pub with_clip: bool,
}

#[derive(Debug, Default)]
pub struct RequestQueue {
    limits: QueueLimits,
    items: Vec<QueuedTrack>,
    active_requester_id: Option<String>,
    user_last_redeem: HashMap<String, u64>,
    user_request_timestamps: HashMap<String, Vec<u64>>,
    last_global_request_at: Option<u64>,
    recent_urls: HashMap<String, u64>,
    banned_urls: HashSet<String>,
}

impl RequestQueue {
    pub fn new(limits: QueueLimits) -> Self {
        Self {
            limits,
            items: Vec::new(),
            active_requester_id: None,
            user_last_redeem: HashMap::new(),
            user_request_timestamps: HashMap::new(),
            last_global_request_at: None,
            recent_urls: HashMap::new(),
            banned_urls: HashSet::new(),
        }
    }

    pub fn update_limits(&mut self, limits: QueueLimits) {
        self.limits = limits;
    }

    pub fn set_active_requester(&mut self, requester_id: Option<String>) {
        self.active_requester_id = requester_id.filter(|id| !id.is_empty());
    }

    pub fn reset_user_limits(&mut self) {
        self.user_last_redeem.clear();
        self.user_request_timestamps.clear();
        self.last_global_request_at = None;
        self.recent_urls.clear();
    }

    pub fn load_bans(&mut self, path: &Path) {
        if let Ok(raw) = fs::read_to_string(path)
            && let Ok(list) = serde_json::from_str::<Vec<String>>(&raw)
        {
            self.banned_urls = list.into_iter().collect();
        }
    }

    pub fn save_bans(&self, path: &Path) {
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let mut list: Vec<&String> = self.banned_urls.iter().collect();
        list.sort();
        if let Ok(json) = serde_json::to_string_pretty(&list) {
            write_atomic_json(path, &json);
        }
    }

    pub fn ban_url(&mut self, url: impl Into<String>) {
        self.banned_urls.insert(url.into());
    }

    pub fn unban_url(&mut self, url: &str) -> bool {
        self.banned_urls.remove(url)
    }

    pub fn banned_urls_sorted(&self) -> Vec<String> {
        let mut list: Vec<String> = self.banned_urls.iter().cloned().collect();
        list.sort();
        list
    }

    pub fn clear_bans(&mut self) {
        self.banned_urls.clear();
    }

    pub fn is_banned(&self, url: &str) -> bool {
        self.banned_urls.contains(url)
    }

    /// Check whether a canonical resolved URL is banned or was recently requested.
    pub fn check_resolved_url(&mut self, resolved_url: &str) -> Result<(), String> {
        if self.is_banned(resolved_url) {
            return Err("Этот трек находится в чёрном списке канала.".to_string());
        }
        if self.limits.dedup_window_seconds > 0 {
            let now = now_unix();
            let window = self.limits.dedup_window_seconds;
            self.recent_urls
                .retain(|_, ts| now.saturating_sub(*ts) <= window);
            if self.recent_urls.contains_key(resolved_url) {
                return Err("Этот трек уже был заказан недавно.".to_string());
            }
        }
        Ok(())
    }

    pub fn can_add(&mut self, requester_id: &str, canonical_url: &str) -> Result<(), String> {
        self.check_resolved_url(canonical_url)?;

        if self.limits.max_per_user > 0 {
            let mut count = self
                .items
                .iter()
                .filter(|it| it.requester_id == requester_id)
                .count();
            let active_matches = self.limits.count_active_track_in_user_limit
                && !requester_id.is_empty()
                && self.active_requester_id.as_deref() == Some(requester_id);
            if active_matches {
                count += 1;
            }
            if count >= self.limits.max_per_user {
                return Err(if active_matches {
                    format!(
                        "У вас уже {count} трек(а) в очереди/эфире (лимит {}).",
                        self.limits.max_per_user
                    )
                } else {
                    format!(
                        "У вас уже {count} треков в очереди (лимит {}).",
                        self.limits.max_per_user
                    )
                });
            }
        }

        let now = now_unix();
        if self.limits.max_per_user_window > 0 && self.limits.user_limit_window_seconds > 0 {
            let window = self.limits.user_limit_window_seconds;
            let entries = self
                .user_request_timestamps
                .entry(requester_id.to_string())
                .or_default();
            entries.retain(|ts| now.saturating_sub(*ts) <= window);
            if entries.len() >= self.limits.max_per_user_window {
                let oldest = entries.iter().copied().min().unwrap_or(now);
                let rem_secs = window.saturating_sub(now.saturating_sub(oldest));
                let wait_label = if rem_secs >= 60 {
                    format!("{} мин", rem_secs.div_ceil(60))
                } else {
                    format!("{rem_secs} с")
                };
                return Err(format!(
                    "Достигнут лимит: {} треков за {} мин (следующий через {wait_label}).",
                    self.limits.max_per_user_window,
                    (window / 60).max(1)
                ));
            }
        }

        if self.limits.user_cooldown_seconds > 0
            && let Some(&last) = self.user_last_redeem.get(requester_id)
        {
            let elapsed = now.saturating_sub(last);
            if elapsed < self.limits.user_cooldown_seconds {
                let rem = self.limits.user_cooldown_seconds - elapsed;
                return Err(format!("Повторный заказ возможен через {rem} с."));
            }
        }

        if self.limits.global_cooldown_seconds > 0
            && let Some(last_global) = self.last_global_request_at
        {
            let elapsed = now.saturating_sub(last_global);
            if elapsed < self.limits.global_cooldown_seconds {
                let rem = self.limits.global_cooldown_seconds - elapsed;
                return Err(format!(
                    "Слишком много заказов подряд. Попробуйте через {rem} с."
                ));
            }
        }

        if self.limits.max_queue_size > 0 && self.items.len() >= self.limits.max_queue_size {
            return Err(format!(
                "Очередь заполнена ({} треков).",
                self.limits.max_queue_size
            ));
        }

        Ok(())
    }

    /// Push a track to the queue and return its 1-based position.
    pub fn push(&mut self, item: QueuedTrack) -> usize {
        if !item.requester_id.is_empty() && item.requester_id != "streamer" {
            self.user_last_redeem
                .insert(item.requester_id.clone(), item.redeemed_at);
            self.last_global_request_at = Some(item.redeemed_at);
            let entries = self
                .user_request_timestamps
                .entry(item.requester_id.clone())
                .or_default();
            entries.push(item.redeemed_at);
            if self.limits.user_limit_window_seconds > 0 {
                let window = self.limits.user_limit_window_seconds;
                let now = item.redeemed_at;
                entries.retain(|ts| now.saturating_sub(*ts) <= window);
            }
            if entries.len() > 256 {
                let drain = entries.len() - 256;
                entries.drain(0..drain);
            }
        }
        self.recent_urls
            .insert(item.url.clone(), item.redeemed_at);
        self.items.push(item);
        self.items.len()
    }

    /// Atomically validate queue limits/dedup/bans and push under the same lock.
    pub fn try_push_checked(
        &mut self,
        item: QueuedTrack,
        bypass_limits: bool,
    ) -> Result<usize, String> {
        if !bypass_limits {
            self.can_add(&item.requester_id, &item.url)?;
        }
        Ok(self.push(item))
    }

    pub fn pop_next(&mut self) -> Option<QueuedTrack> {
        if self.items.is_empty() {
            None
        } else {
            Some(self.items.remove(0))
        }
    }

    /// Remove a single track by 0-based index, returning it so its redemption can be refunded.
    pub fn remove_at(&mut self, index: usize) -> Option<QueuedTrack> {
        if index < self.items.len() {
            Some(self.items.remove(index))
        } else {
            None
        }
    }

    /// Reorder a queued item from `from` to `to` (0-based indices).
    pub fn move_item(&mut self, from: usize, to: usize) -> bool {
        if from >= self.items.len() || to >= self.items.len() || from == to {
            return false;
        }
        let item = self.items.remove(from);
        self.items.insert(to, item);
        true
    }

    /// Move a queued item to the very front (index 0) so it plays next.
    pub fn promote_to_front(&mut self, index: usize) -> bool {
        index > 0 && self.move_item(index, 0)
    }

    /// Drain all queued tracks so their Twitch redemptions can be cleanly refunded.
    pub fn drain_all(&mut self) -> Vec<QueuedTrack> {
        std::mem::take(&mut self.items)
    }

    pub fn items(&self) -> &[QueuedTrack] {
        &self.items
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    pub fn has_redemption(&self, redemption_id: &str) -> bool {
        !redemption_id.is_empty() && self.items.iter().any(|it| it.redemption_id == redemption_id)
    }

    pub fn save(&self, path: &Path) {
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Ok(json) = serde_json::to_string_pretty(&self.items) {
            write_atomic_json(path, &json);
        }
    }

    pub fn load(path: &Path, limits: QueueLimits) -> Self {
        let mut q = Self::new(limits);
        if let Ok(raw) = fs::read_to_string(path)
            && let Ok(items) = serde_json::from_str::<Vec<QueuedTrack>>(&raw)
        {
            // Restore queued tracks without polluting live cooldowns or global anti-flood timestamps
            for item in items {
                q.recent_urls.insert(item.url.clone(), item.redeemed_at);
                q.items.push(item);
            }
        }
        q
    }
}

/// Load sorted unique banned track URLs from `banned.json` (used when bot is stopped).
pub fn load_ban_list(path: &Path) -> Vec<String> {
    let Ok(raw) = fs::read_to_string(path) else {
        return Vec::new();
    };
    let Ok(list) = serde_json::from_str::<Vec<String>>(&raw) else {
        return Vec::new();
    };
    let set: HashSet<String> = list
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let mut sorted: Vec<String> = set.into_iter().collect();
    sorted.sort();
    sorted
}

/// Atomically persist sorted unique banned track URLs to `banned.json`.
pub fn save_ban_list(path: &Path, bans: &[String]) {
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let set: HashSet<&str> = bans
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect();
    let mut sorted: Vec<&str> = set.into_iter().collect();
    sorted.sort();
    if let Ok(json) = serde_json::to_string_pretty(&sorted) {
        write_atomic_json(path, &json);
    }
}

/// Load played track history from `history.json` (newest first, capped at `MAX_HISTORY_ITEMS`).
pub fn load_history(path: &Path) -> Vec<HistoryEntry> {
    let Ok(raw) = fs::read_to_string(path) else {
        return Vec::new();
    };
    let Ok(mut entries) = serde_json::from_str::<Vec<HistoryEntry>>(&raw) else {
        return Vec::new();
    };
    entries.truncate(MAX_HISTORY_ITEMS);
    entries
}

/// Insert a played track at the front (newest first) and cap history length.
pub fn append_history(entries: &mut Vec<HistoryEntry>, entry: HistoryEntry) {
    entries.insert(0, entry);
    entries.truncate(MAX_HISTORY_ITEMS);
}

/// Atomically persist played track history to `history.json`.
pub fn save_history(path: &Path, entries: &[HistoryEntry]) {
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_string_pretty(entries) {
        write_atomic_json(path, &json);
    }
}

fn write_atomic_json(path: &Path, json: &str) {
    let tmp = path.with_extension("json.tmp");
    if fs::write(&tmp, json).is_ok() {
        if fs::rename(&tmp, path).is_err() {
            let _ = fs::write(path, json);
            let _ = fs::remove_file(&tmp);
        }
    } else {
        let _ = fs::write(path, json);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_track(user: &str, url: &str) -> QueuedTrack {
        QueuedTrack {
            title: "Sample".into(),
            url: url.into(),
            duration_seconds: Some(180),
            provider: "YouTube".into(),
            requires_proxy: true,
            requester_id: user.into(),
            requester_name: user.into(),
            redemption_id: "red-1".into(),
            reward_id: "rew-1".into(),
            redeemed_at: now_unix(),
            with_clip: false,
        }
    }

    #[test]
    fn enforces_limits_cooldown_and_dedup() {
        let mut q = RequestQueue::new(QueueLimits {
            max_queue_size: 3,
            max_per_user: 1,
            user_cooldown_seconds: 60,
            max_track_seconds: 360,
            ..QueueLimits::default()
        });

        assert!(q
            .can_add("u1", "https://www.youtube.com/watch?v=11111111111")
            .is_ok());
        assert_eq!(
            q.push(sample_track("u1", "https://www.youtube.com/watch?v=11111111111")),
            1
        );

        assert!(q
            .can_add("u2", "https://www.youtube.com/watch?v=11111111111")
            .is_err());
        assert!(q
            .can_add("u1", "https://www.youtube.com/watch?v=22222222222")
            .is_err());
        assert!(q
            .can_add("u2", "https://www.youtube.com/watch?v=22222222222")
            .is_ok());
    }

    #[test]
    fn remove_at_drain_and_ban_list_work() {
        let ban_path = std::env::temp_dir().join("tmsbot_ban_test.json");
        let mut q = RequestQueue::new(QueueLimits::default());
        q.push(sample_track("u1", "https://youtu.be/aaaaaaaaaaa"));
        q.push(sample_track("u2", "https://youtu.be/bbbbbbbbbbb"));

        let removed = q.remove_at(0).expect("remove first");
        assert_eq!(removed.url, "https://youtu.be/aaaaaaaaaaa");
        assert_eq!(q.items().len(), 1);

        q.ban_url("https://youtu.be/ccccccccccc");
        q.save_bans(&ban_path);

        let drained = q.drain_all();
        assert_eq!(drained.len(), 1);
        assert!(q.is_empty());

        let mut q2 = RequestQueue::new(QueueLimits::default());
        q2.load_bans(&ban_path);
        assert!(q2.is_banned("https://youtu.be/ccccccccccc"));
        assert!(q2
            .check_resolved_url("https://youtu.be/ccccccccccc")
            .is_err());
        let _ = fs::remove_file(&ban_path);
    }

    #[test]
    fn persistence_roundtrip() {
        let path = std::env::temp_dir().join("tmsbot_queue_test.json");
        let mut q = RequestQueue::new(QueueLimits::default());
        q.push(sample_track("u1", "https://vkvideo.ru/video-1_2"));
        q.save(&path);

        let mut loaded = RequestQueue::load(&path, QueueLimits::default());
        assert_eq!(loaded.items().len(), 1);
        assert_eq!(loaded.pop_next().unwrap().url, "https://vkvideo.ru/video-1_2");
        assert!(loaded.is_empty());
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn update_limits_applies_live() {
        let mut q = RequestQueue::new(QueueLimits {
            max_queue_size: 1,
            max_per_user: 1,
            user_cooldown_seconds: 60,
            max_track_seconds: 300,
            ..QueueLimits::default()
        });
        q.push(sample_track("u1", "https://youtu.be/11111111111"));
        assert!(q.can_add("u2", "https://youtu.be/22222222222").is_err());

        q.update_limits(QueueLimits {
            max_queue_size: 5,
            max_per_user: 2,
            user_cooldown_seconds: 0,
            max_track_seconds: 600,
            ..QueueLimits::default()
        });
        assert!(q.can_add("u2", "https://youtu.be/22222222222").is_ok());
        assert!(q.can_add("u1", "https://youtu.be/33333333333").is_ok());
    }

    #[test]
    fn try_push_checked_rejects_limit_and_duplicate_atomically() {
        let mut q = RequestQueue::new(QueueLimits {
            max_queue_size: 2,
            max_per_user: 1,
            user_cooldown_seconds: 0,
            max_track_seconds: 300,
            ..QueueLimits::default()
        });

        assert_eq!(
            q.try_push_checked(sample_track("u1", "https://youtu.be/11111111111"), false),
            Ok(1)
        );
        // Same user exceeds max_per_user
        assert!(
            q.try_push_checked(sample_track("u1", "https://youtu.be/22222222222"), false)
                .is_err()
        );
        // Different user duplicate URL
        assert!(
            q.try_push_checked(sample_track("u2", "https://youtu.be/11111111111"), false)
                .is_err()
        );
        // Second user valid URL fills queue
        assert_eq!(
            q.try_push_checked(sample_track("u2", "https://youtu.be/22222222222"), false),
            Ok(2)
        );
        // Third user hits max_queue_size
        assert!(
            q.try_push_checked(sample_track("u3", "https://youtu.be/33333333333"), false)
                .is_err()
        );
        assert_eq!(q.items().len(), 2);

        // Streamer/tester bypass still succeeds
        assert_eq!(
            q.try_push_checked(sample_track("u3", "https://youtu.be/33333333333"), true),
            Ok(3)
        );
    }

    #[test]
    fn ban_list_helpers_manage_add_remove_clear_and_persistence() {
        let path = std::env::temp_dir().join("tmsbot_ban_helpers_test.json");
        let _ = fs::remove_file(&path);

        let initial = vec![
            "https://youtu.be/bbbbbbbbbbb".to_string(),
            "https://youtu.be/aaaaaaaaaaa".to_string(),
            "https://youtu.be/aaaaaaaaaaa".to_string(),
            "  ".to_string(),
        ];
        save_ban_list(&path, &initial);
        assert_eq!(
            load_ban_list(&path),
            vec![
                "https://youtu.be/aaaaaaaaaaa".to_string(),
                "https://youtu.be/bbbbbbbbbbb".to_string(),
            ]
        );

        let mut q = RequestQueue::new(QueueLimits::default());
        q.load_bans(&path);
        assert!(q.unban_url("https://youtu.be/aaaaaaaaaaa"));
        assert!(!q.unban_url("https://youtu.be/missing"));
        assert_eq!(
            q.banned_urls_sorted(),
            vec!["https://youtu.be/bbbbbbbbbbb".to_string()]
        );

        q.clear_bans();
        assert!(q.banned_urls_sorted().is_empty());
        q.save_bans(&path);
        assert!(load_ban_list(&path).is_empty());
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn reordering_queue_items_works_and_guards_bounds() {
        let mut q = RequestQueue::new(QueueLimits::default());
        q.push(sample_track("u1", "https://youtu.be/aaaaaaaaaaa"));
        q.push(sample_track("u2", "https://youtu.be/bbbbbbbbbbb"));
        q.push(sample_track("u3", "https://youtu.be/ccccccccccc"));

        assert!(!q.move_item(1, 1));
        assert!(!q.move_item(0, 5));
        assert!(!q.move_item(5, 0));
        assert!(!q.promote_to_front(0));

        assert!(q.move_item(2, 1));
        assert_eq!(q.items()[1].requester_id, "u3");
        assert_eq!(q.items()[2].requester_id, "u2");

        assert!(q.promote_to_front(2));
        let ids: Vec<&str> = q.items().iter().map(|i| i.requester_id.as_str()).collect();
        assert_eq!(ids, vec!["u2", "u1", "u3"]);
    }

    #[test]
    fn history_persistence_orders_newest_first_and_caps_size() {
        let path = std::env::temp_dir().join("tmsbot_history_test.json");
        let _ = fs::remove_file(&path);

        let mut hist = Vec::new();
        for i in 0..(MAX_HISTORY_ITEMS + 5) {
            append_history(
                &mut hist,
                HistoryEntry {
                    title: format!("Track {i}"),
                    url: format!("https://youtu.be/id{i:09}"),
                    duration_seconds: Some(120),
                    provider: "YouTube".into(),
                    requester_name: "viewer".into(),
                    with_clip: false,
                    played_at: i as u64,
                },
            );
        }
        assert_eq!(hist.len(), MAX_HISTORY_ITEMS);
        assert_eq!(hist[0].title, format!("Track {}", MAX_HISTORY_ITEMS + 4));
        assert_eq!(hist[MAX_HISTORY_ITEMS - 1].title, "Track 5");

        save_history(&path, &hist);
        let loaded = load_history(&path);
        assert_eq!(loaded, hist);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn active_track_counts_toward_per_user_limit_when_enabled() {
        let mut q = RequestQueue::new(QueueLimits {
            max_per_user: 1,
            count_active_track_in_user_limit: true,
            user_cooldown_seconds: 0,
            ..QueueLimits::default()
        });
        q.set_active_requester(Some("u1".into()));
        assert!(q.can_add("u1", "https://youtu.be/11111111111").is_err());
        assert!(q.can_add("u2", "https://youtu.be/11111111111").is_ok());

        q.update_limits(QueueLimits {
            max_per_user: 1,
            count_active_track_in_user_limit: false,
            user_cooldown_seconds: 0,
            ..QueueLimits::default()
        });
        assert!(q.can_add("u1", "https://youtu.be/11111111111").is_ok());

        q.set_active_requester(None);
        q.update_limits(QueueLimits {
            max_per_user: 1,
            count_active_track_in_user_limit: true,
            user_cooldown_seconds: 0,
            ..QueueLimits::default()
        });
        assert!(q.can_add("u1", "https://youtu.be/11111111111").is_ok());
    }

    #[test]
    fn rolling_window_limit_and_reset_work() {
        let mut q = RequestQueue::new(QueueLimits {
            max_per_user: 0,
            max_per_user_window: 2,
            user_limit_window_seconds: 3600,
            user_cooldown_seconds: 0,
            dedup_window_seconds: 0,
            ..QueueLimits::default()
        });
        q.push(sample_track("u1", "https://youtu.be/11111111111"));
        q.pop_next();
        q.push(sample_track("u1", "https://youtu.be/22222222222"));
        q.pop_next();
        assert!(q.can_add("u1", "https://youtu.be/33333333333").is_err());
        assert!(q.can_add("u2", "https://youtu.be/33333333333").is_ok());

        q.reset_user_limits();
        assert!(q.can_add("u1", "https://youtu.be/33333333333").is_ok());
    }

    #[test]
    fn global_cooldown_and_configurable_dedup_work() {
        let mut q = RequestQueue::new(QueueLimits {
            user_cooldown_seconds: 0,
            global_cooldown_seconds: 30,
            dedup_window_seconds: 0,
            ..QueueLimits::default()
        });
        q.push(sample_track("u1", "https://youtu.be/11111111111"));
        assert!(q.can_add("u2", "https://youtu.be/22222222222").is_err());

        // Disabling global cooldown allows immediate duplicate when dedup_window_seconds == 0
        q.update_limits(QueueLimits {
            user_cooldown_seconds: 0,
            global_cooldown_seconds: 0,
            dedup_window_seconds: 0,
            ..QueueLimits::default()
        });
        assert!(q.can_add("u2", "https://youtu.be/11111111111").is_ok());

        // Re-enabling dedup blocks the duplicate URL
        q.update_limits(QueueLimits {
            user_cooldown_seconds: 0,
            global_cooldown_seconds: 0,
            dedup_window_seconds: 1800,
            ..QueueLimits::default()
        });
        assert!(q.can_add("u2", "https://youtu.be/11111111111").is_err());
    }
}
