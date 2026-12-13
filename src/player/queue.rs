//! Thread-safe request queue with per-user limits, cooldowns, 30-minute deduplication, and persistence.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

pub const DEDUP_WINDOW_SECONDS: u64 = 1800; // 30 minutes

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueLimits {
    pub max_queue_size: usize,
    pub max_per_user: usize,
    pub user_cooldown_seconds: u64,
    pub max_track_seconds: u64,
}

impl Default for QueueLimits {
    fn default() -> Self {
        Self {
            max_queue_size: 20,
            max_per_user: 2,
            user_cooldown_seconds: 60,
            max_track_seconds: 360,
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
}

#[derive(Debug, Default)]
pub struct RequestQueue {
    limits: QueueLimits,
    items: Vec<QueuedTrack>,
    user_last_redeem: HashMap<String, u64>,
    recent_urls: HashMap<String, u64>,
}

impl RequestQueue {
    pub fn new(limits: QueueLimits) -> Self {
        Self {
            limits,
            items: Vec::new(),
            user_last_redeem: HashMap::new(),
            recent_urls: HashMap::new(),
        }
    }

    pub fn can_add(&mut self, requester_id: &str, canonical_url: &str) -> Result<(), String> {
        let now = now_unix();
        self.recent_urls
            .retain(|_, ts| now.saturating_sub(*ts) <= DEDUP_WINDOW_SECONDS);

        if self.recent_urls.contains_key(canonical_url) {
            return Err("Этот трек уже был заказан недавно.".to_string());
        }

        if self.limits.max_per_user > 0 {
            let count = self
                .items
                .iter()
                .filter(|it| it.requester_id == requester_id)
                .count();
            if count >= self.limits.max_per_user {
                return Err(format!(
                    "У вас уже {count} треков в очереди (лимит {}).",
                    self.limits.max_per_user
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
        self.user_last_redeem
            .insert(item.requester_id.clone(), item.redeemed_at);
        self.recent_urls
            .insert(item.url.clone(), item.redeemed_at);
        self.items.push(item);
        self.items.len()
    }

    pub fn pop_next(&mut self) -> Option<QueuedTrack> {
        if self.items.is_empty() {
            None
        } else {
            Some(self.items.remove(0))
        }
    }

    pub fn clear(&mut self) {
        self.items.clear();
    }

    pub fn items(&self) -> &[QueuedTrack] {
        &self.items
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    pub fn save(&self, path: &Path) {
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Ok(json) = serde_json::to_string_pretty(&self.items) {
            let _ = fs::write(path, json);
        }
    }

    pub fn load(path: &Path, limits: QueueLimits) -> Self {
        let mut q = Self::new(limits);
        if let Ok(raw) = fs::read_to_string(path)
            && let Ok(items) = serde_json::from_str::<Vec<QueuedTrack>>(&raw)
        {
            for item in items {
                q.push(item);
            }
        }
        q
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
            redemption_id: String::new(),
            reward_id: String::new(),
            redeemed_at: now_unix(),
        }
    }

    #[test]
    fn enforces_limits_cooldown_and_dedup() {
        let mut q = RequestQueue::new(QueueLimits {
            max_queue_size: 3,
            max_per_user: 1,
            user_cooldown_seconds: 60,
            max_track_seconds: 360,
        });

        assert!(q.can_add("u1", "https://www.youtube.com/watch?v=11111111111").is_ok());
        assert_eq!(q.push(sample_track("u1", "https://www.youtube.com/watch?v=11111111111")), 1);

        // Duplicate rejected even for another user
        assert!(q.can_add("u2", "https://www.youtube.com/watch?v=11111111111").is_err());

        // Same user rejected by max_per_user
        assert!(q.can_add("u1", "https://www.youtube.com/watch?v=22222222222").is_err());

        // Different user allowed
        assert!(q.can_add("u2", "https://www.youtube.com/watch?v=22222222222").is_ok());
    }

    #[test]
    fn persistence_roundtrip() {
        let path = std::env::temp_dir().join("twitch_musicbot_queue_test.json");
        let mut q = RequestQueue::new(QueueLimits::default());
        q.push(sample_track("u1", "https://vkvideo.ru/video-1_2"));
        q.save(&path);

        let mut loaded = RequestQueue::load(&path, QueueLimits::default());
        assert_eq!(loaded.items().len(), 1);
        assert_eq!(loaded.pop_next().unwrap().url, "https://vkvideo.ru/video-1_2");
        assert!(loaded.is_empty());
        let _ = fs::remove_file(&path);
    }
}
