//! Concurrent track resolution, redemption claim guard, queue/ban syncing, and chat replies.

use crate::bot::BotUiUpdate;
use crate::config::{NetworkConfig, TwitchConfig};
use crate::player::queue::{QueuedTrack, RequestQueue};
use crate::player::resolver::{
    check_content_policy, check_source_policy, parse_request_input, resolve_track, ResolveOptions,
};
use crate::triggers::twitch::api::TwitchApi;
use crate::triggers::twitch::auth::TwitchAuth;
use crate::triggers::twitch::{is_builtin_tester, is_in_whitelist, is_user_banned, normalize_login};
use crate::web::{SharedLiveState, TrackSummary};

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, Notify, Semaphore};

pub(crate) fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub(crate) struct InFlightGuard {
    id: String,
    set: Arc<Mutex<HashSet<String>>>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.set.lock().unwrap().remove(&self.id);
    }
}

/// Atomically claim a Twitch redemption so duplicate deliveries or startup recovery
/// can never enqueue/process the same `redemption_id` twice while in-flight, queued, or playing.
///
/// - Returns `Some(None)` for non-redemption requests (empty `redemption_id`).
/// - Returns `Some(Some(guard))` when claimed exclusively until `guard` drops.
/// - Returns `None` if already queued, currently playing, or currently being resolved.
pub(crate) fn try_claim_redemption(
    redemption_id: &str,
    queue: &Mutex<RequestQueue>,
    active_redemption_id: &Mutex<Option<String>>,
    in_flight: &Arc<Mutex<HashSet<String>>>,
) -> Option<Option<InFlightGuard>> {
    if redemption_id.is_empty() {
        return Some(None);
    }
    if queue.lock().unwrap().has_redemption(redemption_id) {
        return None;
    }
    if active_redemption_id.lock().unwrap().as_deref() == Some(redemption_id) {
        return None;
    }
    let mut set = in_flight.lock().unwrap();
    if !set.insert(redemption_id.to_string()) {
        return None;
    }
    Some(Some(InFlightGuard {
        id: redemption_id.to_string(),
        set: Arc::clone(in_flight),
    }))
}

/// Shared context passed to spawned async request-resolution tasks.
#[derive(Clone)]
pub(crate) struct RequestContext {
    pub(crate) live_twitch: Arc<Mutex<TwitchConfig>>,
    pub(crate) live_network: Arc<Mutex<NetworkConfig>>,
    pub(crate) yt_dlp_path: Arc<String>,
    pub(crate) bin_dir: Arc<PathBuf>,
    pub(crate) effective_proxy: Arc<Option<String>>,
    pub(crate) api: Arc<TwitchApi>,
    pub(crate) auth: Arc<tokio::sync::Mutex<TwitchAuth>>,
    pub(crate) broadcaster_id: Arc<String>,
    pub(crate) broadcaster_login: Arc<String>,
    pub(crate) manageable_rewards: Arc<Mutex<HashSet<String>>>,
    pub(crate) queue: Arc<Mutex<RequestQueue>>,
    pub(crate) queue_path: Arc<PathBuf>,
    pub(crate) queue_closed: Arc<AtomicBool>,
    pub(crate) wake_player: Arc<Notify>,
    pub(crate) live: Arc<SharedLiveState>,
    pub(crate) ui_tx: mpsc::UnboundedSender<BotUiUpdate>,
    pub(crate) resolve_sem: Arc<Semaphore>,
}

pub(crate) fn sync_ui_and_overlay(
    queue: &Mutex<RequestQueue>,
    live: &SharedLiveState,
    ui_tx: &mpsc::UnboundedSender<BotUiUpdate>,
    now_playing: Option<TrackSummary>,
) {
    let items: Vec<TrackSummary> = queue
        .lock()
        .unwrap()
        .items()
        .iter()
        .map(|t| TrackSummary {
            title: t.title.clone(),
            url: t.url.clone(),
            requester: t.requester_name.clone(),
            provider: t.provider.clone(),
            duration_seconds: t.duration_seconds,
            with_clip: t.with_clip,
        })
        .collect();

    let queue_lines: Vec<String> = items
        .iter()
        .enumerate()
        .map(|(i, t)| {
            let tag = if t.with_clip { "Клип · " } else { "" };
            format!("#{:02}  {}{} — @{}", i + 1, tag, t.title, t.requester)
        })
        .collect();

    let np_text = now_playing
        .as_ref()
        .map(|t| {
            let tag = if t.with_clip { "Клип · " } else { "" };
            format!("{} — @{} · {}{}", t.title, t.requester, tag, t.provider)
        })
        .unwrap_or_else(|| "Ничего не играет".to_string());

    live.update(|snap| {
        snap.now_playing = now_playing;
        snap.queue = items;
        if snap.now_playing.is_none() {
            snap.elapsed_seconds = 0;
            snap.player_paused = false;
        }
    });
    let _ = ui_tx.send(BotUiUpdate::QueueChanged {
        now_playing: np_text,
        queue_lines,
    });
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn handle_song_request(
    ctx: RequestContext,
    user_id: String,
    user_login: String,
    user_name: String,
    input: String,
    redemption_id: String,
    reward_id: String,
    with_clip: bool,
    is_manual_streamer: bool,
    is_mod: bool,
    bypass_limits: bool,
) {
    let _permit = match ctx.resolve_sem.acquire().await {
        Ok(p) => p,
        Err(_) => return,
    };

    let refund_or_reply = |reason: String| {
        let ctx = ctx.clone();
        let red_id = redemption_id.clone();
        let rew_id = reward_id.clone();
        let uname = user_name.clone();
        async move {
            if is_manual_streamer {
                let _ = ctx
                    .ui_tx
                    .send(BotUiUpdate::Status(format!("Не удалось добавить: {reason}")));
                return;
            }
            let (auto_refund, announce) = {
                let tc = ctx.live_twitch.lock().unwrap();
                (tc.auto_refund_on_error, tc.announce_in_chat)
            };
            let can_manage = !rew_id.is_empty()
                && ctx.manageable_rewards.lock().unwrap().contains(&rew_id);
            if can_manage && auto_refund && !red_id.is_empty() {
                let _ = ctx
                    .api
                    .update_redemption(&ctx.auth, &ctx.broadcaster_id, &rew_id, &red_id, "CANCELED")
                    .await;
            }
            if announce {
                let prefix = if can_manage && !red_id.is_empty() && auto_refund {
                    "↩ Баллы возвращены: "
                } else {
                    "✗ "
                };
                ctx.api
                    .send_chat_message(
                        &ctx.auth,
                        &ctx.broadcaster_id,
                        &ctx.broadcaster_id,
                        &format!("@{uname}, {prefix}{reason}"),
                    )
                    .await;
            }
        }
    };

    let is_broadcaster = is_manual_streamer
        || (!ctx.broadcaster_login.is_empty()
            && !user_login.is_empty()
            && normalize_login(&user_login) == normalize_login(&ctx.broadcaster_login));
    let is_tester = is_builtin_tester(&user_login);
    let full_bypass = bypass_limits || is_manual_streamer || is_broadcaster || is_tester;

    let tc = ctx.live_twitch.lock().unwrap().clone();

    if !full_bypass && is_user_banned(&user_login, &tc.banned_users) {
        refund_or_reply("Вам ограничен доступ к заказу музыки на этом канале.".to_string()).await;
        return;
    }

    let limit_bypass = full_bypass
        || (tc.whitelist_bypasses_limits && is_in_whitelist(&user_login, &tc.sr_whitelist))
        || (tc.mods_bypass_limits && is_mod);

    if !limit_bypass && ctx.queue_closed.load(Ordering::Relaxed) {
        refund_or_reply("Приём новых заказов временно закрыт.".to_string()).await;
        return;
    }

    let parsed = match parse_request_input(&input, tc.allow_text_search || full_bypass) {
        Ok(p) => p,
        Err(reason) => {
            refund_or_reply(reason).await;
            return;
        }
    };

    if !full_bypass
        && let Err(reason) = check_source_policy(&parsed, &tc)
    {
        refund_or_reply(reason).await;
        return;
    }

    if !limit_bypass {
        let check = ctx.queue.lock().unwrap().can_add(&user_id, &parsed.target);
        if let Err(reason) = check {
            refund_or_reply(reason).await;
            return;
        }
    } else if !full_bypass && ctx.queue.lock().unwrap().is_banned(&parsed.target) {
        refund_or_reply("Этот трек находится в чёрном списке канала.".to_string()).await;
        return;
    }

    let (force_ipv4, cookies_browser, cookies_file) = {
        let net = ctx.live_network.lock().unwrap();
        (
            net.force_ipv4,
            net.cookies_browser.clone(),
            net.cookies_file.clone(),
        )
    };
    let opts = ResolveOptions {
        yt_dlp_path: &ctx.yt_dlp_path,
        bin_dir: &ctx.bin_dir,
        proxy_url: ctx.effective_proxy.as_deref(),
        force_ipv4,
        cookies_browser: (!cookies_browser.is_empty()).then_some(cookies_browser.as_str()),
        cookies_file: (!cookies_file.is_empty()).then_some(cookies_file.as_str()),
        timeout_secs: 25,
    };

    let resolved = match resolve_track(&parsed, &opts).await {
        Ok(t) => t,
        Err(reason) => {
            refund_or_reply(reason).await;
            return;
        }
    };

    // Post-resolve content policy, ban list, and dedup check on canonical resolved URL
    if !full_bypass
        && let Err(reason) = check_content_policy(&resolved, &tc)
    {
        refund_or_reply(reason).await;
        return;
    }

    if !limit_bypass {
        let post_check = ctx.queue.lock().unwrap().check_resolved_url(&resolved.url);
        if let Err(reason) = post_check {
            refund_or_reply(reason).await;
            return;
        }
    } else if !full_bypass && ctx.queue.lock().unwrap().is_banned(&resolved.url) {
        refund_or_reply("Этот трек находится в чёрном списке канала.".to_string()).await;
        return;
    }

    let push_res = {
        let mut q = ctx.queue.lock().unwrap();
        let res = q.try_push_checked(
            QueuedTrack {
                title: resolved.title.clone(),
                url: resolved.url,
                duration_seconds: resolved.duration_seconds,
                provider: resolved.provider.label().to_string(),
                requires_proxy: resolved.provider.requires_proxy(),
                requester_id: user_id,
                requester_name: user_name.clone(),
                redemption_id: redemption_id.clone(),
                reward_id: reward_id.clone(),
                redeemed_at: now_unix(),
                with_clip,
            },
            limit_bypass,
        );
        if res.is_ok() {
            q.save(&ctx.queue_path);
        }
        res
    };
    let pos = match push_res {
        Ok(pos) => pos,
        Err(reason) => {
            refund_or_reply(reason).await;
            return;
        }
    };

    let np = ctx.live.read().now_playing;
    sync_ui_and_overlay(&ctx.queue, &ctx.live, &ctx.ui_tx, np);
    ctx.wake_player.notify_one();

    if !is_manual_streamer && ctx.live_twitch.lock().unwrap().announce_in_chat {
        let kind_tag = if with_clip { " [клип]" } else { "" };
        ctx.api
            .send_chat_message(
                &ctx.auth,
                &ctx.broadcaster_id,
                &ctx.broadcaster_id,
                &format!(
                    "✅ {user_name} заказал{kind_tag}: {} ({}, позиция #{pos})",
                    resolved.title,
                    resolved.provider.label()
                ),
            )
            .await;
    }
}
