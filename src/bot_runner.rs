//! Standalone Twitch Channel Points Song Request orchestrator:
//! - Smart reward lifecycle (auto-unpause on start, auto-pause on stop, duplicate conflict handling,
//!   live title/cost sync, pending UNFULFILLED recovery)
//! - Non-blocking concurrent track resolution (`tokio::spawn` + semaphore) so `!skip`/UI never freeze
//! - Live `mpv` JSON IPC (real-time volume, Play/Pause, live elapsed/duration progress bar)
//! - Full moderation: per-track remove with automatic refund, clear-with-refund, ban list, manual add

use crate::config::{AppConfig, NetworkConfig, TwitchConfig, YoutubeTransportMode};
use crate::media::arbiter::{AudioLease, BackgroundAudioArbiter};
use crate::network::is_proxy_reachable;
use crate::network::tls_split::TlsSplitProxy;
use crate::player::bins::{bin_dir, check_engine_status};
use crate::player::mpv::{play_track, MpvControl, PlayOptions, PlayOutcome, PlaybackProgress};
use crate::player::queue::{QueueLimits, QueuedTrack, RequestQueue};
use crate::player::resolver::{
    parse_request_input, resolve_clip_stream, resolve_track, ResolveOptions, ResolvedClipStream,
};
use crate::triggers::twitch::api::{TwitchApi, DEFAULT_REWARD_PROMPT};
use crate::triggers::twitch::auth::TwitchAuth;
use crate::triggers::twitch::eventsub::{
    run_eventsub_loop, TwitchEvent, SUB_CHAT_MESSAGE, SUB_REDEMPTION,
};
use crate::triggers::twitch::{
    can_use_free_sr, is_builtin_tester, normalize_clip_command, normalize_command,
    parse_chat_command, ChatCommand,
};
use crate::web::{ClipEvent, ClipHub, ControlCommand, LiveSnapshot, TrackSummary};

use serde_json::json;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, oneshot, Notify, Semaphore};
use tracing::{info, warn};

#[derive(Debug, Clone)]
pub enum BotUiUpdate {
    Status(String),
    RewardInfo {
        for_clip: bool,
        reward_id: Option<String>,
        status_note: String,
    },
    Running(bool),
    QueueChanged {
        now_playing: String,
        queue_lines: Vec<String>,
    },
    Progress {
        elapsed_sec: u64,
        duration_sec: Option<u64>,
        paused: bool,
    },
    BackgroundPaused(bool),
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

struct InFlightGuard {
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
fn try_claim_redemption(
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
struct RequestContext {
    live_twitch: Arc<Mutex<TwitchConfig>>,
    live_network: Arc<Mutex<NetworkConfig>>,
    yt_dlp_path: Arc<String>,
    bin_dir: Arc<PathBuf>,
    effective_proxy: Arc<Option<String>>,
    api: Arc<TwitchApi>,
    auth: Arc<tokio::sync::Mutex<TwitchAuth>>,
    broadcaster_id: Arc<String>,
    manageable_rewards: Arc<Mutex<HashSet<String>>>,
    queue: Arc<Mutex<RequestQueue>>,
    queue_path: Arc<PathBuf>,
    wake_player: Arc<Notify>,
    overlay_state: Arc<Mutex<LiveSnapshot>>,
    ui_tx: mpsc::UnboundedSender<BotUiUpdate>,
    resolve_sem: Arc<Semaphore>,
}

/// Run the full Twitch Song Request bot until `stop_rx` is signaled.
#[allow(clippy::too_many_arguments)]
pub async fn run_twitch_bot(
    config: AppConfig,
    config_dir: PathBuf,
    auth: Arc<tokio::sync::Mutex<TwitchAuth>>,
    api: Arc<TwitchApi>,
    arbiter: Arc<BackgroundAudioArbiter>,
    overlay_state: Arc<Mutex<LiveSnapshot>>,
    clip_hub: Arc<Mutex<ClipHub>>,
    mut control_rx: mpsc::UnboundedReceiver<ControlCommand>,
    ui_tx: mpsc::UnboundedSender<BotUiUpdate>,
    mut stop_rx: oneshot::Receiver<()>,
) {
    let _ = ui_tx.send(BotUiUpdate::Running(true));
    let _ = ui_tx.send(BotUiUpdate::Status("Проверка авторизации Twitch и движка...".into()));

    // 1. Validate Twitch auth on the single shared TwitchAuth instance
    let (broadcaster_id, broadcaster_login) = {
        let mut a = auth.lock().await;
        a.set_client_credentials(
            config.twitch.client_id.clone(),
            config.twitch.client_secret.clone(),
        );
        if let Err(err) = a
            .validate_session(config.twitch.enable_channel_points)
            .await
        {
            let _ = ui_tx.send(BotUiUpdate::Status(format!("Ошибка авторизации: {err}")));
            let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                for_clip: false,
                reward_id: None,
                status_note: err,
            });
            let _ = ui_tx.send(BotUiUpdate::Running(false));
            return;
        }
        let stored = a.stored().cloned().unwrap();
        (stored.user_id, stored.login)
    };

    // 2. Check mpv / yt-dlp availability
    let engine = check_engine_status(&config_dir).await;
    let (Some(yt_dlp_path), Some(mpv_path)) =
        (engine.yt_dlp_path.clone(), engine.mpv_path.clone())
    else {
        let _ = ui_tx.send(BotUiUpdate::Status(format!(
            "Движок не готов ({}). Откройте вкладку «Настройки» и нажмите «Установить / обновить»",
            engine.summary()
        )));
        let _ = ui_tx.send(BotUiUpdate::Running(false));
        return;
    };

    // 3. Resolve effective YouTube/SoundCloud transport:
    //    In `Auto` mode, verify any saved `proxy_url` is actually accepting connections right now;
    //    if it is dead/closed (e.g. Hiddify/v2rayN was closed), fall back cleanly to built-in TLS-Split.
    let saved_proxy = config.network.proxy_url.trim();
    let auto_use_saved_proxy = if config.network.youtube_transport == YoutubeTransportMode::Auto
        && !saved_proxy.is_empty()
    {
        if is_proxy_reachable(saved_proxy).await {
            true
        } else {
            warn!(
                "Сохранённый прокси ({saved_proxy}) недоступен — в режиме Auto переключаюсь на встроенный Userspace TLS-Split"
            );
            false
        }
    } else {
        false
    };

    let split_proxy = match config.network.youtube_transport {
        YoutubeTransportMode::UserspaceTlsSplit => {
            match TlsSplitProxy::start(0, config.network.force_ipv4).await {
                Ok(p) => Some(p),
                Err(e) => {
                    warn!("Не удалось запустить встроенный TLS-Split прокси: {e}");
                    None
                }
            }
        }
        YoutubeTransportMode::Auto if !auto_use_saved_proxy => {
            match TlsSplitProxy::start(0, config.network.force_ipv4).await {
                Ok(p) => Some(p),
                Err(e) => {
                    warn!("Не удалось запустить встроенный TLS-Split прокси: {e}");
                    None
                }
            }
        }
        _ => None,
    };

    let effective_proxy: Option<String> = match config.network.youtube_transport {
        YoutubeTransportMode::DirectOnly => None,
        YoutubeTransportMode::LocalProxy => {
            (!saved_proxy.is_empty()).then(|| saved_proxy.to_string())
        }
        YoutubeTransportMode::UserspaceTlsSplit => split_proxy.as_ref().map(|p| p.http_proxy_url()),
        YoutubeTransportMode::Auto => {
            if auto_use_saved_proxy {
                Some(saved_proxy.to_string())
            } else {
                split_proxy.as_ref().map(|s| s.http_proxy_url())
            }
        }
    };

    // 4. Smart dual Channel Points rewards lifecycle:
    //    - Reward #1: audio-only (`mpv`)
    //    - Reward #2: with video clip (OBS Browser Source `/clip`) when `clip_enabled == true`
    let mut reward_id: Option<String> = None;
    let mut clip_reward_id: Option<String> = None;
    let manageable_rewards: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let mut reward_warning: Option<String> = None;

    if config.twitch.enable_channel_points {
        match api
            .ensure_reward(
                &auth,
                &broadcaster_id,
                &config.twitch.managed_reward_id,
                &config.twitch.reward_title,
                config.twitch.reward_cost,
                DEFAULT_REWARD_PROMPT,
                true,
            )
            .await
        {
            Ok(res) => {
                if res.manageable {
                    manageable_rewards.lock().unwrap().insert(res.reward_id.clone());
                }
                let note = res.note.unwrap_or_else(|| {
                    format!(
                        "Аудио-награда «{}» ({} баллов) активна",
                        config.twitch.reward_title, config.twitch.reward_cost
                    )
                });
                if !res.manageable {
                    reward_warning = Some("аудио-награда в режиме чтения (см. вкладку «Twitch»)".to_string());
                }
                let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                    for_clip: false,
                    reward_id: Some(res.reward_id.clone()),
                    status_note: note,
                });
                reward_id = Some(res.reward_id);
            }
            Err(err) => {
                warn!("Аудио-награда за баллы недоступна ({err}); чат-команды продолжат работать.");
                reward_warning = Some(err.clone());
                let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                    for_clip: false,
                    reward_id: None,
                    status_note: format!("Баллы недоступны: {err}"),
                });
            }
        }

        if config.twitch.clip_enabled {
            match api
                .ensure_reward(
                    &auth,
                    &broadcaster_id,
                    &config.twitch.clip_reward_id,
                    &config.twitch.clip_reward_title,
                    config.twitch.clip_reward_cost,
                    DEFAULT_REWARD_PROMPT,
                    true,
                )
                .await
            {
                Ok(res) => {
                    if res.manageable {
                        manageable_rewards.lock().unwrap().insert(res.reward_id.clone());
                    }
                    let note = res.note.unwrap_or_else(|| {
                        format!(
                            "Клип-награда «{}» ({} баллов) активна",
                            config.twitch.clip_reward_title, config.twitch.clip_reward_cost
                        )
                    });
                    let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                        for_clip: true,
                        reward_id: Some(res.reward_id.clone()),
                        status_note: note,
                    });
                    clip_reward_id = Some(res.reward_id);
                }
                Err(err) => {
                    warn!("Клип-награда за баллы недоступна ({err}).");
                    let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                        for_clip: true,
                        reward_id: None,
                        status_note: format!("Клип-награда недоступна: {err}"),
                    });
                }
            }
        } else if !config.twitch.clip_reward_id.is_empty() && config.twitch.auto_pause_reward {
            // Keep clip reward paused while clip mode is disabled
            let _ = api
                .set_reward_paused(&auth, &broadcaster_id, &config.twitch.clip_reward_id, true)
                .await;
        }
    }

    // 5. Queue + ban list + playback loop
    let queue_path = config_dir.join("queue.json");
    let ban_path = config_dir.join("banned.json");
    let limits = QueueLimits {
        max_queue_size: config.twitch.max_queue_size,
        max_per_user: config.twitch.max_per_user,
        user_cooldown_seconds: config.twitch.user_cooldown_seconds,
        max_track_seconds: config.twitch.max_track_seconds,
    };
    let mut initial_queue = RequestQueue::load(&queue_path, limits);
    initial_queue.load_bans(&ban_path);
    let queue = Arc::new(Mutex::new(initial_queue));

    let wake_player = Arc::new(Notify::new());
    let live_volume = Arc::new(AtomicU8::new(config.twitch.player_volume.clamp(5, 100)));
    let clip_enabled = Arc::new(AtomicBool::new(config.twitch.clip_enabled));
    {
        let mut hub = clip_hub.lock().unwrap();
        hub.clip_enabled = config.twitch.clip_enabled;
        hub.desired_volume = config.twitch.player_volume.clamp(5, 100);
    }
    let mpv_ctrl_slot: Arc<Mutex<Option<mpsc::UnboundedSender<MpvControl>>>> =
        Arc::new(Mutex::new(None));
    let (play_stop_tx, mut play_stop_rx) = oneshot::channel::<()>();

    {
        let mut snap = overlay_state.lock().unwrap();
        snap.bot_running = true;
    }

    let live_twitch = Arc::new(Mutex::new(config.twitch.clone()));
    let live_network = Arc::new(Mutex::new(config.network.clone()));
    let in_flight_redemptions: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let active_redemption_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

    let req_ctx = RequestContext {
        live_twitch: Arc::clone(&live_twitch),
        live_network: Arc::clone(&live_network),
        yt_dlp_path: Arc::new(yt_dlp_path.clone()),
        bin_dir: Arc::new(bin_dir(&config_dir)),
        effective_proxy: Arc::new(effective_proxy.clone()),
        api: Arc::clone(&api),
        auth: Arc::clone(&auth),
        broadcaster_id: Arc::new(broadcaster_id.clone()),
        manageable_rewards: Arc::clone(&manageable_rewards),
        queue: Arc::clone(&queue),
        queue_path: Arc::new(queue_path.clone()),
        wake_player: Arc::clone(&wake_player),
        overlay_state: Arc::clone(&overlay_state),
        ui_tx: ui_tx.clone(),
        resolve_sem: Arc::new(Semaphore::new(3)),
    };

    sync_ui_and_overlay(&queue, &overlay_state, &ui_tx, None);

    // Recover pending UNFULFILLED redemptions created right before bot start (both audio & clip rewards)
    for (rid_opt, with_clip) in [(reward_id.as_deref(), false), (clip_reward_id.as_deref(), true)] {
        if let Some(rid) = rid_opt
            && manageable_rewards.lock().unwrap().contains(rid)
        {
            let pending = api
                .get_unfulfilled_redemptions(&auth, &broadcaster_id, rid)
                .await;
            for red in pending {
                if let Some(in_flight_guard) = try_claim_redemption(
                    &red.id,
                    &queue,
                    &active_redemption_id,
                    &in_flight_redemptions,
                ) {
                    let ctx = req_ctx.clone();
                    tokio::spawn(async move {
                        let _guard = in_flight_guard;
                        handle_song_request(
                            ctx,
                            red.user_id,
                            red.user_name,
                            red.user_input,
                            red.id,
                            red.reward_id,
                            with_clip,
                            false,
                            false,
                        )
                        .await;
                    });
                }
            }
        }
    }

    // Spawn playback task with live mpv JSON IPC
    let playback_task = {
        let queue = Arc::clone(&queue);
        let queue_path = queue_path.clone();
        let wake_player = Arc::clone(&wake_player);
        let mpv_ctrl_slot = Arc::clone(&mpv_ctrl_slot);
        let live_volume = Arc::clone(&live_volume);
        let clip_enabled = Arc::clone(&clip_enabled);
        let clip_hub = Arc::clone(&clip_hub);
        let arbiter = Arc::clone(&arbiter);
        let api = Arc::clone(&api);
        let auth = Arc::clone(&auth);
        let manageable_rewards = Arc::clone(&manageable_rewards);
        let active_redemption_id = Arc::clone(&active_redemption_id);
        let overlay_state = Arc::clone(&overlay_state);
        let ui_tx = ui_tx.clone();
        let bdir = bin_dir(&config_dir);
        let yt_dlp_path = yt_dlp_path.clone();
        let effective_proxy = effective_proxy.clone();
        let broadcaster_id = broadcaster_id.clone();
        let live_twitch = Arc::clone(&live_twitch);
        let live_network = Arc::clone(&live_network);

        tokio::spawn(async move {
            let mut holding_lease = false;

            loop {
                let next_track = {
                    let mut q = queue.lock().unwrap();
                    let next = q.pop_next();
                    *active_redemption_id.lock().unwrap() = next
                        .as_ref()
                        .filter(|t| !t.redemption_id.is_empty())
                        .map(|t| t.redemption_id.clone());
                    next
                };
                let Some(track) = next_track else {
                    if holding_lease {
                        tokio::select! {
                            _ = &mut play_stop_rx => {
                                arbiter.release(AudioLease::TwitchPlayer).await;
                                let still_paused = arbiter.is_paused_by_us().await;
                                overlay_state.lock().unwrap().paused_by_bot = still_paused;
                                let _ = ui_tx.send(BotUiUpdate::BackgroundPaused(still_paused));
                                break;
                            }
                            _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                        }
                        if !queue.lock().unwrap().is_empty() {
                            continue;
                        }
                        arbiter.release(AudioLease::TwitchPlayer).await;
                        holding_lease = false;
                        let still_paused = arbiter.is_paused_by_us().await;
                        overlay_state.lock().unwrap().paused_by_bot = still_paused;
                        let _ = ui_tx.send(BotUiUpdate::BackgroundPaused(still_paused));
                        sync_ui_and_overlay(&queue, &overlay_state, &ui_tx, None);
                    }

                    tokio::select! {
                        _ = &mut play_stop_rx => break,
                        _ = wake_player.notified() => continue,
                    }
                };

                queue.lock().unwrap().save(&queue_path);

                // Deterministically acquire background pause lease via centralized arbiter
                if !holding_lease && arbiter.acquire(AudioLease::TwitchPlayer).await {
                    holding_lease = true;
                    overlay_state.lock().unwrap().paused_by_bot = true;
                    let _ = ui_tx.send(BotUiUpdate::BackgroundPaused(true));
                }

                sync_ui_and_overlay(
                    &queue,
                    &overlay_state,
                    &ui_tx,
                    Some(TrackSummary {
                        title: track.title.clone(),
                        url: track.url.clone(),
                        requester: track.requester_name.clone(),
                        provider: track.provider.clone(),
                        duration_seconds: track.duration_seconds,
                        with_clip: track.with_clip,
                    }),
                );

                let announce_start = live_twitch.lock().unwrap().announce_in_chat;

                if announce_start {
                    api.send_chat_message(
                        &auth,
                        &broadcaster_id,
                        &broadcaster_id,
                        &format!(
                            "▶ Сейчас играет: {} (заказ от {})",
                            track.title, track.requester_name
                        ),
                    )
                    .await;
                }

                let (mpv_tx, mpv_rx) = mpsc::unbounded_channel::<MpvControl>();
                let (prog_tx, mut prog_rx) = mpsc::unbounded_channel::<PlaybackProgress>();
                *mpv_ctrl_slot.lock().unwrap() = Some(mpv_tx.clone());

                // Forward live IPC progress to OverlayState & Slint UI
                let prog_overlay = Arc::clone(&overlay_state);
                let prog_ui = ui_tx.clone();
                let fallback_dur = track.duration_seconds;
                let prog_task = tokio::spawn(async move {
                    while let Some(p) = prog_rx.recv().await {
                        let dur = p.duration_seconds.or(fallback_dur);
                        {
                            let mut snap = prog_overlay.lock().unwrap();
                            snap.elapsed_seconds = p.elapsed_seconds;
                            snap.player_paused = p.paused;
                            if let Some(ref mut np) = snap.now_playing && dur.is_some() {
                                np.duration_seconds = dur;
                            }
                        }
                        let _ = prog_ui.send(BotUiUpdate::Progress {
                            elapsed_sec: p.elapsed_seconds,
                            duration_sec: dur,
                            paused: p.paused,
                        });
                    }
                });

                let (cookies_browser, force_ipv4) = {
                    let net = live_network.lock().unwrap();
                    (net.cookies_browser.clone(), net.force_ipv4)
                };

                let play_opts = PlayOptions {
                    mpv_path: &mpv_path,
                    yt_dlp_path: &yt_dlp_path,
                    bin_dir: &bdir,
                    url: &track.url,
                    title: &track.title,
                    requires_proxy: track.requires_proxy,
                    proxy_url: effective_proxy.as_deref(),
                    force_ipv4,
                    cookies_browser: (!cookies_browser.is_empty())
                        .then_some(cookies_browser.as_str()),
                    volume: live_volume.load(Ordering::Relaxed),
                };

                let can_manage = !track.reward_id.is_empty()
                    && manageable_rewards.lock().unwrap().contains(&track.reward_id);

                let result = tokio::select! {
                    _ = &mut play_stop_rx => {
                        let _ = mpv_tx.send(MpvControl::Skip);
                        clip_hub.lock().unwrap().clear_any();
                        let elapsed = overlay_state.lock().unwrap().elapsed_seconds;
                        if can_manage && !track.redemption_id.is_empty() && elapsed >= 15 {
                            let _ = tokio::time::timeout(
                                Duration::from_secs(2),
                                api.update_redemption(
                                    &auth,
                                    &broadcaster_id,
                                    &track.reward_id,
                                    &track.redemption_id,
                                    "FULFILLED",
                                ),
                            )
                            .await;
                        }
                        if holding_lease {
                            arbiter.release(AudioLease::TwitchPlayer).await;
                        }
                        let still_paused = arbiter.is_paused_by_us().await;
                        overlay_state.lock().unwrap().paused_by_bot = still_paused;
                        let _ = ui_tx.send(BotUiUpdate::BackgroundPaused(still_paused));
                        *active_redemption_id.lock().unwrap() = None;
                        prog_task.abort();
                        break;
                    }
                    res = play_track_with_optional_clip(
                        &play_opts,
                        track.with_clip,
                        &clip_enabled,
                        &clip_hub,
                        mpv_rx,
                        prog_tx,
                    ) => res,
                };

                *mpv_ctrl_slot.lock().unwrap() = None;
                *active_redemption_id.lock().unwrap() = None;
                prog_task.abort();

                let _ = ui_tx.send(BotUiUpdate::Progress {
                    elapsed_sec: 0,
                    duration_sec: None,
                    paused: false,
                });

                match result {
                    Ok(PlayOutcome::Finished | PlayOutcome::Skipped) => {
                        if can_manage && !track.redemption_id.is_empty() {
                            let _ = api
                                .update_redemption(
                                    &auth,
                                    &broadcaster_id,
                                    &track.reward_id,
                                    &track.redemption_id,
                                    "FULFILLED",
                                )
                                .await;
                        }
                    }
                    Err(err) => {
                        warn!("Ошибка воспроизведения '{}': {err}", track.title);
                        let (announce_err, auto_refund) = {
                            let tc = live_twitch.lock().unwrap();
                            (tc.announce_in_chat, tc.auto_refund_on_error)
                        };
                        if can_manage && auto_refund && !track.redemption_id.is_empty() {
                            let _ = api
                                .update_redemption(
                                    &auth,
                                    &broadcaster_id,
                                    &track.reward_id,
                                    &track.redemption_id,
                                    "CANCELED",
                                )
                                .await;
                        }
                        if announce_err {
                            api.send_chat_message(
                                &auth,
                                &broadcaster_id,
                                &broadcaster_id,
                                &format!(
                                    "↩ @{}, не удалось проиграть трек: {err}",
                                    track.requester_name
                                ),
                            )
                            .await;
                        }
                    }
                }

                sync_ui_and_overlay(&queue, &overlay_state, &ui_tx, None);
            }
        })
    };

    if !queue.lock().unwrap().is_empty() {
        wake_player.notify_one();
    }

    // 6. Start EventSub WebSocket loop + hourly /oauth2/validate timer (per Twitch OAuth spec)
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let (es_stop_tx, es_stop_rx) = oneshot::channel();
    tokio::spawn(run_eventsub_loop(ev_tx, es_stop_rx));

    let mut current_session_id: Option<String> = None;
    let mut redemptions_subscribed = false;
    let mut enable_chat_commands = config.twitch.enable_chat_commands;
    let mut sr_command = normalize_command(&config.twitch.sr_command);
    let mut sr_clip_command = normalize_clip_command(&config.twitch.sr_clip_command);
    let mut sr_whitelist_only = config.twitch.sr_whitelist_only;
    let mut sr_whitelist = config.twitch.sr_whitelist.clone();

    let mut hourly_validate = tokio::time::interval(Duration::from_secs(3600));
    hourly_validate.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    hourly_validate.tick().await; // skip immediate t=0 tick (already validated on startup)

    let initial_status = match reward_warning {
        Some(ref w) => format!("Активен (@{broadcaster_login}) · {w}"),
        None => format!("Плеер активен (@{broadcaster_login}) — ожидание заказов"),
    };
    let _ = ui_tx.send(BotUiUpdate::Status(initial_status));

    loop {
        tokio::select! {
            _ = &mut stop_rx => {
                info!("Остановка Twitch-бота по запросу пользователя.");
                break;
            }
            _ = hourly_validate.tick() => {
                let enable_cp = live_twitch.lock().unwrap().enable_channel_points;
                let res = auth
                    .lock()
                    .await
                    .validate_session(enable_cp)
                    .await;
                match res {
                    Ok(_) => info!("Ежечасная проверка токена Twitch (/oauth2/validate) пройдена."),
                    Err(err) => {
                        warn!("Ежечасная проверка токена Twitch не удалась: {err}");
                        let _ = ui_tx.send(BotUiUpdate::Status(format!(
                            "Сессия Twitch требует повторного входа: {err}"
                        )));
                    }
                }
            }
            Some(cmd) = control_rx.recv() => {
                match cmd {
                    ControlCommand::Skip => {
                        if let Some(ref tx) = *mpv_ctrl_slot.lock().unwrap() {
                            let _ = tx.send(MpvControl::Skip);
                        }
                    }
                    ControlCommand::TogglePause => {
                        if let Some(ref tx) = *mpv_ctrl_slot.lock().unwrap() {
                            let _ = tx.send(MpvControl::TogglePause);
                        }
                    }
                    ControlCommand::SetVolume(vol) => {
                        let clamped = vol.clamp(5, 100);
                        live_volume.store(clamped, Ordering::Relaxed);
                        if let Some(ref tx) = *mpv_ctrl_slot.lock().unwrap() {
                            let _ = tx.send(MpvControl::SetVolume(clamped));
                        }
                    }
                    ControlCommand::RemoveAt(idx) => {
                        let removed = {
                            let mut q = queue.lock().unwrap();
                            let r = q.remove_at(idx);
                            q.save(&queue_path);
                            r
                        };
                        if let Some(track) = removed {
                            let can_manage = !track.reward_id.is_empty()
                                && manageable_rewards.lock().unwrap().contains(&track.reward_id);
                            if can_manage && !track.redemption_id.is_empty() {
                                let api_c = Arc::clone(&api);
                                let auth_c = Arc::clone(&auth);
                                let bid = broadcaster_id.clone();
                                tokio::spawn(async move {
                                    let _ = api_c
                                        .update_redemption(&auth_c, &bid, &track.reward_id, &track.redemption_id, "CANCELED")
                                        .await;
                                });
                            }
                            let np = overlay_state.lock().unwrap().now_playing.clone();
                            sync_ui_and_overlay(&queue, &overlay_state, &ui_tx, np);
                        }
                    }
                    ControlCommand::ClearQueue => {
                        let drained = {
                            let mut q = queue.lock().unwrap();
                            let d = q.drain_all();
                            q.save(&queue_path);
                            d
                        };
                        if !drained.is_empty() {
                            let api_c = Arc::clone(&api);
                            let auth_c = Arc::clone(&auth);
                            let bid = broadcaster_id.clone();
                            let manageable_snap = manageable_rewards.lock().unwrap().clone();
                            tokio::spawn(async move {
                                for t in drained {
                                    if !t.redemption_id.is_empty()
                                        && manageable_snap.contains(&t.reward_id)
                                    {
                                        let _ = api_c
                                            .update_redemption(&auth_c, &bid, &t.reward_id, &t.redemption_id, "CANCELED")
                                            .await;
                                    }
                                }
                            });
                        }
                        let np = overlay_state.lock().unwrap().now_playing.clone();
                        sync_ui_and_overlay(&queue, &overlay_state, &ui_tx, np);
                    }
                    ControlCommand::AddManual(query) => {
                        let ctx = req_ctx.clone();
                        let login = broadcaster_login.clone();
                        tokio::spawn(async move {
                            handle_song_request(
                                ctx,
                                "streamer".to_string(),
                                login,
                                query,
                                String::new(),
                                String::new(),
                                false,
                                true,
                                true,
                            )
                            .await;
                        });
                    }
                    ControlCommand::BanCurrent => {
                        let url_opt = overlay_state
                            .lock()
                            .unwrap()
                            .now_playing
                            .as_ref()
                            .map(|t| t.url.clone());
                        if let Some(url) = url_opt {
                            let mut q = queue.lock().unwrap();
                            q.ban_url(url);
                            q.save_bans(&ban_path);
                        }
                        if let Some(ref tx) = *mpv_ctrl_slot.lock().unwrap() {
                            let _ = tx.send(MpvControl::Skip);
                        }
                    }
                    ControlCommand::SyncReward {
                        title,
                        cost,
                        for_clip,
                    } => {
                        let target_slot = if for_clip { &mut clip_reward_id } else { &mut reward_id };
                        let label = if for_clip { "Клип-награда" } else { "Аудио-награда" };
                        let mut updated_existing = false;

                        if let Some(ref rid) = *target_slot
                            && manageable_rewards.lock().unwrap().contains(rid)
                        {
                            match api
                                .update_reward(
                                    &auth,
                                    &broadcaster_id,
                                    rid,
                                    Some(&title),
                                    Some(cost),
                                    None,
                                    Some(true),
                                    Some(false),
                                )
                                .await
                            {
                                Ok(()) => {
                                    updated_existing = true;
                                    if !for_clip {
                                        reward_warning = None;
                                    }
                                    let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                                        for_clip,
                                        reward_id: Some(rid.clone()),
                                        status_note: format!(
                                            "{label} синхронизирована: «{title}» ({cost} баллов)"
                                        ),
                                    });
                                    let _ = ui_tx.send(BotUiUpdate::Status(format!(
                                        "Подключено к Twitch (@{broadcaster_login})"
                                    )));
                                }
                                Err(err) => {
                                    warn!("update_reward({rid}) не удался ({err}) — пробую пересоздать");
                                }
                            }
                        }

                        if !updated_existing {
                            match api
                                .ensure_reward(
                                    &auth,
                                    &broadcaster_id,
                                    "",
                                    &title,
                                    cost,
                                    DEFAULT_REWARD_PROMPT,
                                    true,
                                )
                                .await
                            {
                                Ok(res) => {
                                    let new_id = res.reward_id.clone();
                                    if res.manageable {
                                        manageable_rewards.lock().unwrap().insert(new_id.clone());
                                    }
                                    *target_slot = Some(new_id);
                                    if !redemptions_subscribed
                                        && let Some(ref sid) = current_session_id
                                    {
                                        match api
                                            .create_eventsub_subscription(
                                                &auth,
                                                SUB_REDEMPTION,
                                                "1",
                                                json!({ "broadcaster_user_id": broadcaster_id }),
                                                sid,
                                            )
                                            .await
                                        {
                                            Ok(()) => redemptions_subscribed = true,
                                            Err(err) => {
                                                warn!("Ошибка подписки EventSub на баллы: {err}");
                                                reward_warning = Some(err.clone());
                                            }
                                        }
                                    }
                                    let note = res.note.unwrap_or_else(|| {
                                        format!("{label} «{title}» ({cost} баллов) создана и активна")
                                    });
                                    if !for_clip {
                                        if reward_warning.is_none() && !res.manageable {
                                            reward_warning = Some("награда в режиме чтения (см. вкладку «Twitch»)".to_string());
                                        } else if res.manageable && redemptions_subscribed {
                                            reward_warning = None;
                                        }
                                    }
                                    let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                                        for_clip,
                                        reward_id: Some(res.reward_id),
                                        status_note: note,
                                    });
                                    let status = match reward_warning {
                                        Some(ref w) => format!("Подключено (@{broadcaster_login}) · {w}"),
                                        None => format!("Подключено к Twitch (@{broadcaster_login})"),
                                    };
                                    let _ = ui_tx.send(BotUiUpdate::Status(status));
                                }
                                Err(err) => {
                                    if !for_clip {
                                        reward_warning = Some(err.clone());
                                    }
                                    let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                                        for_clip,
                                        reward_id: None,
                                        status_note: format!("Ошибка ({label}): {err}"),
                                    });
                                }
                            }
                        }
                    }
                    ControlCommand::SelectReward {
                        reward_id: new_rid,
                        title,
                        cost,
                        manageable,
                        for_clip,
                    } => {
                        let target_slot = if for_clip { &mut clip_reward_id } else { &mut reward_id };
                        let label = if for_clip { "Клип-награда" } else { "Аудио-награда" };

                        if new_rid.is_empty() {
                            *target_slot = None;
                            if !for_clip {
                                reward_warning = Some("аудио-награда не выбрана (см. вкладку «Twitch»)".to_string());
                            }
                            let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                                for_clip,
                                reward_id: None,
                                status_note: format!("{label} снята. Выберите или создайте новую"),
                            });
                            continue;
                        }

                        if manageable {
                            manageable_rewards.lock().unwrap().insert(new_rid.clone());
                            let should_unpause = !for_clip || clip_enabled.load(Ordering::Relaxed);
                            if should_unpause {
                                let _ = api
                                    .set_reward_paused(&auth, &broadcaster_id, &new_rid, false)
                                    .await;
                            }
                        } else {
                            manageable_rewards.lock().unwrap().remove(&new_rid);
                        }

                        *target_slot = Some(new_rid.clone());

                        // Ensure channel-level redemption subscription is active if enabled later
                        if !redemptions_subscribed
                            && let Some(ref sid) = current_session_id
                            && api
                                .create_eventsub_subscription(
                                    &auth,
                                    SUB_REDEMPTION,
                                    "1",
                                    json!({ "broadcaster_user_id": broadcaster_id }),
                                    sid,
                                )
                                .await
                                .is_ok()
                        {
                            redemptions_subscribed = true;
                        }

                        let note = if manageable {
                            format!("{label} «{title}» ({cost} баллов) активна — авто-возврат и авто-пауза включены")
                        } else {
                            format!("{label} «{title}» ({cost} баллов) — режим чтения (авто-возврат недоступен)")
                        };
                        if !for_clip {
                            reward_warning = if manageable {
                                None
                            } else {
                                Some("награда в режиме чтения (см. вкладку «Twitch»)".to_string())
                            };
                        }

                        let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                            for_clip,
                            reward_id: Some(new_rid),
                            status_note: note,
                        });
                        let status = match reward_warning {
                            Some(ref w) => format!("Подключено (@{broadcaster_login}) · {w}"),
                            None => format!("Подключено к Twitch (@{broadcaster_login})"),
                        };
                        let _ = ui_tx.send(BotUiUpdate::Status(status));
                    }
                    ControlCommand::UpdateChatRules {
                        enable_chat_commands: en,
                        sr_command: cmd,
                        sr_clip_command: clip_cmd,
                        sr_whitelist_only: wl_only,
                        sr_whitelist: wl,
                    } => {
                        enable_chat_commands = en;
                        sr_command = normalize_command(&cmd);
                        sr_clip_command = normalize_clip_command(&clip_cmd);
                        sr_whitelist_only = wl_only;
                        sr_whitelist = wl.clone();
                        {
                            let mut tc = live_twitch.lock().unwrap();
                            tc.enable_chat_commands = en;
                            tc.sr_command = sr_command.clone();
                            tc.sr_clip_command = sr_clip_command.clone();
                            tc.sr_whitelist_only = wl_only;
                            tc.sr_whitelist = wl;
                        }
                        info!(
                            "Правила чат-команд обновлены: enabled={}, cmd={}, clip_cmd={}, whitelist_only={}, users={}",
                            enable_chat_commands,
                            sr_command,
                            sr_clip_command,
                            sr_whitelist_only,
                            sr_whitelist.len()
                        );
                    }
                    ControlCommand::UpdateNetworkConfig(new_net) => {
                        *live_network.lock().unwrap() = *new_net;
                        info!("Сетевые настройки (cookies/IPv4) обновлены без перезапуска");
                    }
                    ControlCommand::UpdateBotConfig(new_tc) => {
                        let prev_cp = live_twitch.lock().unwrap().enable_channel_points;
                        let enable_cp = new_tc.enable_channel_points;
                        let new_reward_id_cfg = new_tc.managed_reward_id.clone();
                        let new_reward_title = new_tc.reward_title.clone();
                        let new_reward_cost = new_tc.reward_cost;
                        let new_clip_id_cfg = new_tc.clip_reward_id.clone();
                        let new_clip_title = new_tc.clip_reward_title.clone();
                        let new_clip_cost = new_tc.clip_reward_cost;

                        enable_chat_commands = new_tc.enable_chat_commands;
                        sr_command = normalize_command(&new_tc.sr_command);
                        sr_clip_command = normalize_clip_command(&new_tc.sr_clip_command);
                        sr_whitelist_only = new_tc.sr_whitelist_only;
                        sr_whitelist = new_tc.sr_whitelist.clone();
                        queue.lock().unwrap().update_limits(QueueLimits {
                            max_queue_size: new_tc.max_queue_size,
                            max_per_user: new_tc.max_per_user,
                            user_cooldown_seconds: new_tc.user_cooldown_seconds,
                            max_track_seconds: new_tc.max_track_seconds,
                        });
                        *live_twitch.lock().unwrap() = *new_tc;
                        info!("Конфигурация бота обновлена без перезапуска");

                        if !prev_cp && enable_cp {
                            if !redemptions_subscribed
                                && let Some(ref sid) = current_session_id
                            {
                                match api
                                    .create_eventsub_subscription(
                                        &auth,
                                        SUB_REDEMPTION,
                                        "1",
                                        json!({ "broadcaster_user_id": broadcaster_id }),
                                        sid,
                                    )
                                    .await
                                {
                                    Ok(()) => redemptions_subscribed = true,
                                    Err(err) => {
                                        warn!("Ошибка подписки EventSub на баллы при live-включении: {err}");
                                        reward_warning = Some(err);
                                    }
                                }
                            }
                            if reward_id.is_none() {
                                match api
                                    .ensure_reward(
                                        &auth,
                                        &broadcaster_id,
                                        &new_reward_id_cfg,
                                        &new_reward_title,
                                        new_reward_cost,
                                        DEFAULT_REWARD_PROMPT,
                                        true,
                                    )
                                    .await
                                {
                                    Ok(res) => {
                                        if res.manageable {
                                            manageable_rewards.lock().unwrap().insert(res.reward_id.clone());
                                        }
                                        let note = res.note.unwrap_or_else(|| {
                                            format!(
                                                "Аудио-награда «{}» ({} баллов) активна",
                                                new_reward_title, new_reward_cost
                                            )
                                        });
                                        if res.manageable && redemptions_subscribed {
                                            reward_warning = None;
                                        }
                                        let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                                            for_clip: false,
                                            reward_id: Some(res.reward_id.clone()),
                                            status_note: note,
                                        });
                                        reward_id = Some(res.reward_id);
                                    }
                                    Err(err) => {
                                        warn!("Аудио-награда при live-включении недоступна ({err})");
                                        reward_warning = Some(err.clone());
                                        let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                                            for_clip: false,
                                            reward_id: None,
                                            status_note: format!("Баллы недоступны: {err}"),
                                        });
                                    }
                                }
                            }
                            if clip_enabled.load(Ordering::Relaxed) && clip_reward_id.is_none() {
                                match api
                                    .ensure_reward(
                                        &auth,
                                        &broadcaster_id,
                                        &new_clip_id_cfg,
                                        &new_clip_title,
                                        new_clip_cost,
                                        DEFAULT_REWARD_PROMPT,
                                        true,
                                    )
                                    .await
                                {
                                    Ok(res) => {
                                        if res.manageable {
                                            manageable_rewards.lock().unwrap().insert(res.reward_id.clone());
                                        }
                                        let note = res.note.unwrap_or_else(|| {
                                            format!(
                                                "Клип-награда «{}» ({} баллов) активна",
                                                new_clip_title, new_clip_cost
                                            )
                                        });
                                        let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                                            for_clip: true,
                                            reward_id: Some(res.reward_id.clone()),
                                            status_note: note,
                                        });
                                        clip_reward_id = Some(res.reward_id);
                                    }
                                    Err(err) => {
                                        warn!("Клип-награда при live-включении недоступна ({err})");
                                        let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                                            for_clip: true,
                                            reward_id: None,
                                            status_note: format!("Клип-награда недоступна: {err}"),
                                        });
                                    }
                                }
                            }
                        }
                    }
                    ControlCommand::SetClipEnabled(enabled) => {
                        let prev = clip_enabled.swap(enabled, Ordering::Relaxed);
                        if prev == enabled {
                            continue;
                        }
                        {
                            let mut hub = clip_hub.lock().unwrap();
                            hub.clip_enabled = enabled;
                            if !enabled {
                                hub.clear_any();
                            }
                        }
                        let (cp_enabled, auto_pause, saved_clip_id, clip_title, clip_cost) = {
                            let tc = live_twitch.lock().unwrap();
                            (
                                tc.enable_channel_points,
                                tc.auto_pause_reward,
                                tc.clip_reward_id.clone(),
                                tc.clip_reward_title.clone(),
                                tc.clip_reward_cost,
                            )
                        };
                        if enabled && cp_enabled {
                            if let Some(ref crid) = clip_reward_id {
                                if manageable_rewards.lock().unwrap().contains(crid) {
                                    let _ = api
                                        .set_reward_paused(&auth, &broadcaster_id, crid, false)
                                        .await;
                                }
                            } else if let Ok(res) = api
                                .ensure_reward(
                                    &auth,
                                    &broadcaster_id,
                                    &saved_clip_id,
                                    &clip_title,
                                    clip_cost,
                                    DEFAULT_REWARD_PROMPT,
                                    true,
                                )
                                .await
                            {
                                if res.manageable {
                                    manageable_rewards.lock().unwrap().insert(res.reward_id.clone());
                                }
                                clip_reward_id = Some(res.reward_id.clone());
                                let note = res.note.unwrap_or_else(|| {
                                    format!(
                                        "Клип-награда «{}» ({} баллов) активна",
                                        clip_title,
                                        clip_cost
                                    )
                                });
                                let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                                    for_clip: true,
                                    reward_id: Some(res.reward_id),
                                    status_note: note,
                                });
                            }
                        } else if !enabled
                            && auto_pause
                            && let Some(ref crid) = clip_reward_id
                            && manageable_rewards.lock().unwrap().contains(crid)
                        {
                            let _ = api
                                .set_reward_paused(&auth, &broadcaster_id, crid, true)
                                .await;
                        }
                        info!("Режим вывода клипа в OBS: {}", if enabled { "ВКЛ" } else { "ВЫКЛ" });
                    }
                }
            }
            Some(ev) = ev_rx.recv() => {
                match ev {
                    TwitchEvent::SessionWelcome { session_id, is_reconnect } => {
                        current_session_id = Some(session_id.clone());
                        if !is_reconnect {
                            redemptions_subscribed = false;
                            if live_twitch.lock().unwrap().enable_channel_points {
                                // Subscribe at channel level so changing/recreating rewards in UI
                                // never drops or requires re-registering the EventSub subscription.
                                match api
                                    .create_eventsub_subscription(
                                        &auth,
                                        SUB_REDEMPTION,
                                        "1",
                                        json!({ "broadcaster_user_id": broadcaster_id }),
                                        &session_id,
                                    )
                                    .await
                                {
                                    Ok(()) => redemptions_subscribed = true,
                                    Err(err) => {
                                        warn!("Ошибка подписки EventSub на баллы канала: {err}");
                                        if reward_warning.is_none() {
                                            reward_warning = Some(format!("EventSub баллов: {err}"));
                                        }
                                    }
                                }
                            }
                            if let Err(err) = api
                                .create_eventsub_subscription(
                                    &auth,
                                    SUB_CHAT_MESSAGE,
                                    "1",
                                    json!({ "broadcaster_user_id": broadcaster_id, "user_id": broadcaster_id }),
                                    &session_id,
                                )
                                .await
                            {
                                warn!("Ошибка подписки EventSub на чат: {err}");
                            }
                        }
                        let status = match reward_warning {
                            Some(ref w) => format!("Подключено (@{broadcaster_login}) · {w}"),
                            None => format!("Подключено к Twitch (@{broadcaster_login})"),
                        };
                        let _ = ui_tx.send(BotUiUpdate::Status(status));
                    }
                    TwitchEvent::Redemption(red) => {
                        let is_audio = reward_id.as_deref() == Some(red.reward_id.as_str());
                        let is_clip = clip_enabled.load(Ordering::Relaxed)
                            && clip_reward_id.as_deref() == Some(red.reward_id.as_str());
                        if !is_audio && !is_clip {
                            continue;
                        }
                        let Some(in_flight_guard) = try_claim_redemption(
                            &red.redemption_id,
                            &queue,
                            &active_redemption_id,
                            &in_flight_redemptions,
                        ) else {
                            continue;
                        };
                        let with_clip = is_clip && !is_audio;
                        let ctx = req_ctx.clone();
                        tokio::spawn(async move {
                            let _guard = in_flight_guard;
                            handle_song_request(
                                ctx,
                                red.user_id,
                                red.user_name,
                                red.user_input,
                                red.redemption_id,
                                red.reward_id,
                                with_clip,
                                false,
                                false,
                            )
                            .await;
                        });
                    }
                    TwitchEvent::ChatMessage(msg) => {
                        let tester = is_builtin_tester(&msg.user_login);
                        let Some(cmd) =
                            parse_chat_command(&msg.text, &sr_command, &sr_clip_command)
                        else {
                            continue;
                        };
                        match cmd {
                            ChatCommand::SongRequest { query, with_clip } => {
                                let allowed = tester
                                    || (enable_chat_commands
                                        && can_use_free_sr(
                                            &msg.user_login,
                                            &broadcaster_login,
                                            sr_whitelist_only,
                                            &sr_whitelist,
                                        ));
                                if !allowed {
                                    continue;
                                }
                                let effective_clip = with_clip && clip_enabled.load(Ordering::Relaxed);
                                let ctx = req_ctx.clone();
                                tokio::spawn(async move {
                                    handle_song_request(
                                        ctx,
                                        msg.user_id,
                                        msg.user_name,
                                        query,
                                        String::new(),
                                        String::new(),
                                        effective_clip,
                                        false,
                                        tester,
                                    )
                                    .await;
                                });
                            }
                            ChatCommand::Skip if enable_chat_commands && msg.is_mod_or_broadcaster => {
                                if let Some(ref tx) = *mpv_ctrl_slot.lock().unwrap() {
                                    let _ = tx.send(MpvControl::Skip);
                                }
                            }
                            ChatCommand::NowPlaying if enable_chat_commands => {
                                if !live_twitch.lock().unwrap().announce_in_chat {
                                    continue;
                                }
                                let reply = match overlay_state.lock().unwrap().now_playing.clone() {
                                    Some(t) => format!("🎵 Сейчас играет: {} (заказал {})", t.title, t.requester),
                                    None => "Сейчас играет фоновая музыка.".to_string(),
                                };
                                let api_c = Arc::clone(&api);
                                let auth_c = Arc::clone(&auth);
                                let bid = broadcaster_id.clone();
                                tokio::spawn(async move {
                                    api_c.send_chat_message(&auth_c, &bid, &bid, &reply).await;
                                });
                            }
                            ChatCommand::Queue if enable_chat_commands => {
                                if !live_twitch.lock().unwrap().announce_in_chat {
                                    continue;
                                }
                                let list: Vec<String> = queue
                                    .lock()
                                    .unwrap()
                                    .items()
                                    .iter()
                                    .take(5)
                                    .enumerate()
                                    .map(|(i, t)| format!("#{} {}", i + 1, t.title))
                                    .collect();
                                let reply = if list.is_empty() {
                                    "Очередь заказов пуста.".to_string()
                                } else {
                                    format!("Очередь: {}", list.join(" | "))
                                };
                                let api_c = Arc::clone(&api);
                                let auth_c = Arc::clone(&auth);
                                let bid = broadcaster_id.clone();
                                tokio::spawn(async move {
                                    api_c.send_chat_message(&auth_c, &bid, &bid, &reply).await;
                                });
                            }
                            ChatCommand::Skip
                            | ChatCommand::NowPlaying
                            | ChatCommand::Queue => {}
                        }
                    }
                    TwitchEvent::Revoked { sub_type, status } => {
                        warn!("EventSub подписка отозвана: {sub_type} ({status})");
                        if sub_type == SUB_REDEMPTION {
                            redemptions_subscribed = false;
                        }
                        let msg = format!(
                            "Подписка Twitch отозвана ({sub_type}: {status}) — выйдите и войдите заново"
                        );
                        let _ = ui_tx.send(BotUiUpdate::Status(msg.clone()));
                        if sub_type == SUB_REDEMPTION {
                            let _ = ui_tx.send(BotUiUpdate::RewardInfo {
                                for_clip: false,
                                reward_id: None,
                                status_note: msg,
                            });
                        }
                    }
                    TwitchEvent::Disconnected { reason } => {
                        let _ = ui_tx.send(BotUiUpdate::Status(format!("Twitch: {reason}")));
                    }
                }
            }
        }
    }

    // Auto-pause BOTH manageable Twitch Channel Points rewards on bot stop
    if live_twitch.lock().unwrap().auto_pause_reward {
        for rid_opt in [reward_id.as_deref(), clip_reward_id.as_deref()] {
            if let Some(rid) = rid_opt
                && manageable_rewards.lock().unwrap().contains(rid)
            {
                info!("Ставлю награду Twitch {rid} на паузу (бот остановлен).");
                let _ = api
                    .set_reward_paused(&auth, &broadcaster_id, rid, true)
                    .await;
            }
        }
    }

    let _ = es_stop_tx.send(());
    let _ = play_stop_tx.send(());
    clip_hub.lock().unwrap().clear_any();
    let _ = playback_task.await;
    if let Some(p) = split_proxy {
        p.stop();
    }
    {
        let still_paused = arbiter.is_paused_by_us().await;
        let mut snap = overlay_state.lock().unwrap();
        snap.bot_running = false;
        snap.now_playing = None;
        snap.paused_by_bot = still_paused;
        snap.player_paused = false;
        snap.elapsed_seconds = 0;
    }
    let _ = ui_tx.send(BotUiUpdate::Running(false));
    let _ = ui_tx.send(BotUiUpdate::Status("Бот остановлен (награда на паузе)".into()));
}

/// Route playback to either OBS Browser Source `/clip` (video + audio via `<video>`) when
/// the track was ordered `with_clip`, `clip_enabled` is ON, and OBS `/clip` has an active
/// heartbeat; otherwise play audio-only via headless `mpv`.
/// Automatically falls back to `mpv` if no progressive stream is available or if CEF fails to start.
async fn play_track_with_optional_clip(
    opts: &PlayOptions<'_>,
    with_clip: bool,
    clip_enabled: &AtomicBool,
    clip_hub: &Mutex<ClipHub>,
    mut ctrl_rx: mpsc::UnboundedReceiver<MpvControl>,
    progress_tx: mpsc::UnboundedSender<PlaybackProgress>,
) -> Result<PlayOutcome, String> {
    let want_clip = with_clip && clip_enabled.load(Ordering::Relaxed);
    let obs_ready = want_clip && clip_hub.lock().unwrap().is_client_connected();

    if obs_ready {
        let resolve_opts = ResolveOptions {
            yt_dlp_path: opts.yt_dlp_path,
            bin_dir: opts.bin_dir,
            proxy_url: opts.proxy_url,
            force_ipv4: opts.force_ipv4,
            cookies_browser: opts.cookies_browser,
            timeout_secs: 20,
        };

        match resolve_clip_stream(opts.url, opts.requires_proxy, &resolve_opts).await {
            Ok(stream) => {
                match play_via_cef_clip(
                    opts,
                    stream,
                    clip_enabled,
                    clip_hub,
                    &mut ctrl_rx,
                    &progress_tx,
                )
                .await
                {
                    Ok(outcome) => return Ok(outcome),
                    Err((cef_err, started_playing)) => {
                        if started_playing {
                            return Err(cef_err);
                        }
                        warn!(
                            "OBS /clip не смог запустить '{}' ({cef_err}) — проигрываю через mpv",
                            opts.title
                        );
                    }
                }
            }
            Err(err) => {
                warn!(
                    "Видеопоток для '{}' недоступен ({err}) — проигрываю через mpv",
                    opts.title
                );
            }
        }
    } else if want_clip {
        info!(
            "Режим клипа включён, но /clip в OBS не открыт — проигрываю '{}' через mpv",
            opts.title
        );
    }

    play_track(opts, ctrl_rx, progress_tx).await
}

/// Drive playback of a single track inside OBS Browser Source `/clip` (video + audio, no `mpv`).
/// Returns `Err((reason, started_playing))` so startup failures can seamlessly fall back to `mpv`.
async fn play_via_cef_clip(
    opts: &PlayOptions<'_>,
    stream: ResolvedClipStream,
    clip_enabled: &AtomicBool,
    clip_hub: &Mutex<ClipHub>,
    ctrl_rx: &mut mpsc::UnboundedReceiver<MpvControl>,
    progress_tx: &mpsc::UnboundedSender<PlaybackProgress>,
) -> Result<PlayOutcome, (String, bool)> {
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let proxy_for_stream = opts
        .requires_proxy
        .then_some(opts.proxy_url)
        .flatten()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let seq = clip_hub.lock().unwrap().start_clip(
        stream.stream_url,
        stream.headers,
        stream.content_type,
        proxy_for_stream,
        opts.volume,
        ev_tx,
    );

    info!("OBS /clip старт (#{seq}): '{}' ({})", opts.title, opts.url);

    let mut started_playing = false;
    let mut disconnected_ticks = 0u32;
    let mut start_wait_ticks = 0u32;
    let mut watchdog = tokio::time::interval(Duration::from_secs(1));

    let outcome = loop {
        tokio::select! {
            maybe_ctrl = ctrl_rx.recv() => {
                match maybe_ctrl {
                    Some(MpvControl::Skip) | None => {
                        info!("OBS /clip пропущен (#{seq}): '{}'", opts.title);
                        break Ok(PlayOutcome::Skipped);
                    }
                    Some(MpvControl::TogglePause) => {
                        let mut hub = clip_hub.lock().unwrap();
                        hub.desired_paused = !hub.desired_paused;
                    }
                    Some(MpvControl::SetVolume(v)) => {
                        let mut hub = clip_hub.lock().unwrap();
                        hub.desired_volume = v.clamp(5, 100);
                    }
                }
            }
            maybe_ev = ev_rx.recv() => {
                let Some(ev) = maybe_ev else {
                    break Ok(PlayOutcome::Skipped);
                };
                match ev {
                    ClipEvent::Progress {
                        seq: ev_seq,
                        elapsed_seconds,
                        duration_seconds,
                        paused,
                    } if ev_seq == seq => {
                        if elapsed_seconds > 0 || duration_seconds.is_some() {
                            started_playing = true;
                        }
                        let _ = progress_tx.send(PlaybackProgress {
                            elapsed_seconds,
                            duration_seconds,
                            paused,
                        });
                    }
                    ClipEvent::Ended { seq: ev_seq } if ev_seq == seq => {
                        info!("OBS /clip завершил трек (#{seq}): '{}'", opts.title);
                        break Ok(PlayOutcome::Finished);
                    }
                    ClipEvent::Error {
                        seq: ev_seq,
                        message,
                    } if ev_seq == seq => {
                        warn!("OBS /clip ошибка (#{seq}) для '{}': {message}", opts.title);
                        break Err((message, started_playing));
                    }
                    _ => {}
                }
            }
            _ = watchdog.tick() => {
                if !clip_enabled.load(Ordering::Relaxed) {
                    info!("Режим клипа выключен во время трека (#{seq}) — останавливаю клип");
                    break Ok(PlayOutcome::Skipped);
                }
                let connected = clip_hub.lock().unwrap().is_client_connected();
                if !connected {
                    disconnected_ticks += 1;
                    if disconnected_ticks >= 8 {
                        warn!("OBS /clip отключился во время воспроизведения (#{seq})");
                        break Err(("OBS Browser Source /clip был закрыт".to_string(), started_playing));
                    }
                } else {
                    disconnected_ticks = 0;
                }
                if !started_playing {
                    start_wait_ticks += 1;
                    if start_wait_ticks >= 18 {
                        warn!("OBS /clip не начал воспроизведение за 18с (#{seq})");
                        break Err(("Таймаут старта видео в OBS /clip".to_string(), false));
                    }
                }
            }
        }
    };

    clip_hub.lock().unwrap().clear_clip(seq);
    outcome
}

fn sync_ui_and_overlay(
    queue: &Mutex<RequestQueue>,
    overlay_state: &Mutex<LiveSnapshot>,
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

    {
        let mut snap = overlay_state.lock().unwrap();
        snap.now_playing = now_playing;
        snap.queue = items;
        if snap.now_playing.is_none() {
            snap.elapsed_seconds = 0;
            snap.player_paused = false;
        }
    }
    let _ = ui_tx.send(BotUiUpdate::QueueChanged {
        now_playing: np_text,
        queue_lines,
    });
}

#[allow(clippy::too_many_arguments)]
async fn handle_song_request(
    ctx: RequestContext,
    user_id: String,
    user_name: String,
    input: String,
    redemption_id: String,
    reward_id: String,
    with_clip: bool,
    is_manual_streamer: bool,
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

    let (allow_search, max_secs) = {
        let tc = ctx.live_twitch.lock().unwrap();
        (tc.allow_text_search, tc.max_track_seconds)
    };

    let parsed = match parse_request_input(&input, allow_search || is_manual_streamer || bypass_limits) {
        Ok(p) => p,
        Err(reason) => {
            refund_or_reply(reason).await;
            return;
        }
    };

    if !is_manual_streamer && !bypass_limits {
        let check = ctx.queue.lock().unwrap().can_add(&user_id, &parsed.target);
        if let Err(reason) = check {
            refund_or_reply(reason).await;
            return;
        }
    }

    let (force_ipv4, cookies_browser) = {
        let net = ctx.live_network.lock().unwrap();
        (net.force_ipv4, net.cookies_browser.clone())
    };
    let opts = ResolveOptions {
        yt_dlp_path: &ctx.yt_dlp_path,
        bin_dir: &ctx.bin_dir,
        proxy_url: ctx.effective_proxy.as_deref(),
        force_ipv4,
        cookies_browser: (!cookies_browser.is_empty()).then_some(cookies_browser.as_str()),
        timeout_secs: 25,
    };

    let resolved = match resolve_track(&parsed, &opts).await {
        Ok(t) => t,
        Err(reason) => {
            refund_or_reply(reason).await;
            return;
        }
    };

    // Post-resolve ban + dedup check on canonical resolved URL (catches duplicate text searches too!)
    if !is_manual_streamer && !bypass_limits {
        let post_check = ctx.queue.lock().unwrap().check_resolved_url(&resolved.url);
        if let Err(reason) = post_check {
            refund_or_reply(reason).await;
            return;
        }

        if max_secs > 0
            && let Some(dur) = resolved.duration_seconds
            && dur > max_secs
        {
            refund_or_reply(format!(
                "Трек слишком длинный ({} мин, лимит {} мин).",
                dur / 60,
                max_secs / 60
            ))
            .await;
            return;
        }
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
            is_manual_streamer || bypass_limits,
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

    let np = ctx.overlay_state.lock().unwrap().now_playing.clone();
    sync_ui_and_overlay(&ctx.queue, &ctx.overlay_state, &ctx.ui_tx, np);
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
