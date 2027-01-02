//! Standalone Twitch Channel Points Song Request orchestrator:
//! - Smart reward lifecycle (auto-unpause on start, auto-pause on stop, duplicate conflict handling,
//!   live title/cost sync, pending UNFULFILLED recovery)
//! - Non-blocking concurrent track resolution (`src/bot/requests.rs`)
//! - Live `mpv` / OBS `/clip` playback loop (`src/bot/playback.rs`)
//! - Full moderation: per-track remove with automatic refund, clear-with-refund, ban list, manual add

mod playback;
mod requests;

use crate::bot::playback::spawn_playback_task;
use crate::bot::requests::{
    handle_song_request, sync_ui_and_overlay, try_claim_redemption, RequestContext,
};
use crate::config::{AppConfig, YoutubeTransportMode};
use crate::media::arbiter::BackgroundAudioArbiter;
use crate::network::is_proxy_reachable;
use crate::network::tls_split::TlsSplitProxy;
use crate::player::bins::{bin_dir, check_engine_status};
use crate::player::mpv::MpvControl;
use crate::player::queue::{load_history, HistoryEntry, QueueLimits, RequestQueue};
use crate::player::resolver::{cleanup_stale_clip_files, parse_request_input};
use crate::triggers::twitch::api::{TwitchApi, DEFAULT_REWARD_PROMPT};
use crate::triggers::twitch::auth::TwitchAuth;
use crate::triggers::twitch::eventsub::{
    run_eventsub_loop, TwitchEvent, SUB_CHAT_MESSAGE, SUB_REDEMPTION,
};
use crate::triggers::twitch::{
    can_use_free_sr, is_builtin_tester, normalize_clip_command, normalize_command,
    parse_chat_command, ChatCommand,
};
use crate::web::{ClipHub, ControlCommand, SharedLiveState};

use serde_json::json;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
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
    BanListChanged(Vec<String>),
    HistoryChanged(Vec<HistoryEntry>),
    QueueClosed(bool),
    VolumeChanged(u8),
    Progress {
        elapsed_sec: u64,
        duration_sec: Option<u64>,
        paused: bool,
    },
    BackgroundPaused(bool),
}

/// Run the full Twitch Song Request bot until `stop_rx` is signaled.
#[allow(clippy::too_many_arguments)]
pub async fn run_twitch_bot(
    config: AppConfig,
    config_dir: PathBuf,
    auth: Arc<tokio::sync::Mutex<TwitchAuth>>,
    api: Arc<TwitchApi>,
    arbiter: Arc<BackgroundAudioArbiter>,
    live: Arc<SharedLiveState>,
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
                    reward_warning =
                        Some("аудио-награда в режиме чтения (см. вкладку «Twitch»)".to_string());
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
            let _ = api
                .set_reward_paused(&auth, &broadcaster_id, &config.twitch.clip_reward_id, true)
                .await;
        }
    }

    // 5. Queue + ban list + history + playback loop
    let queue_path = config_dir.join("queue.json");
    let ban_path = config_dir.join("banned.json");
    let history_path = config_dir.join("history.json");
    cleanup_stale_clip_files();
    let limits = QueueLimits::from_twitch_config(&config.twitch);
    let mut initial_queue = RequestQueue::load(&queue_path, limits);
    initial_queue.load_bans(&ban_path);
    let _ = ui_tx.send(BotUiUpdate::BanListChanged(
        initial_queue.banned_urls_sorted(),
    ));
    let queue = Arc::new(Mutex::new(initial_queue));

    let initial_history = load_history(&history_path);
    let _ = ui_tx.send(BotUiUpdate::HistoryChanged(initial_history.clone()));
    let history = Arc::new(Mutex::new(initial_history));

    let wake_player = Arc::new(Notify::new());
    let initial_vol = config.twitch.player_volume.clamp(5, 100);
    let live_volume = Arc::new(AtomicU8::new(initial_vol));
    let live_normalize = Arc::new(AtomicBool::new(config.twitch.normalize_volume));
    let queue_closed = Arc::new(AtomicBool::new(false));
    let clip_enabled = Arc::new(AtomicBool::new(config.twitch.clip_enabled));
    {
        let mut hub = clip_hub.lock().unwrap();
        hub.clip_enabled = config.twitch.clip_enabled;
        hub.desired_volume = initial_vol;
    }
    let mpv_ctrl_slot: Arc<Mutex<Option<mpsc::UnboundedSender<MpvControl>>>> =
        Arc::new(Mutex::new(None));
    let (play_stop_tx, play_stop_rx) = oneshot::channel::<()>();

    live.update(|snap| {
        snap.bot_running = true;
        snap.player_volume = initial_vol;
        snap.queue_closed = false;
    });
    let _ = ui_tx.send(BotUiUpdate::QueueClosed(false));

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
        broadcaster_login: Arc::new(broadcaster_login.clone()),
        manageable_rewards: Arc::clone(&manageable_rewards),
        queue: Arc::clone(&queue),
        queue_path: Arc::new(queue_path.clone()),
        queue_closed: Arc::clone(&queue_closed),
        wake_player: Arc::clone(&wake_player),
        live: Arc::clone(&live),
        ui_tx: ui_tx.clone(),
        resolve_sem: Arc::new(Semaphore::new(3)),
    };

    sync_ui_and_overlay(&queue, &live, &ui_tx, None);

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
                            red.user_login,
                            red.user_name,
                            red.user_input,
                            red.id,
                            red.reward_id,
                            with_clip,
                            false,
                            false,
                            false,
                        )
                        .await;
                    });
                }
            }
        }
    }

    let playback_task = spawn_playback_task(
        Arc::clone(&queue),
        queue_path.clone(),
        Arc::clone(&history),
        history_path.clone(),
        Arc::clone(&wake_player),
        Arc::clone(&mpv_ctrl_slot),
        Arc::clone(&live_volume),
        Arc::clone(&live_normalize),
        Arc::clone(&clip_enabled),
        Arc::clone(&clip_hub),
        Arc::clone(&arbiter),
        Arc::clone(&api),
        Arc::clone(&auth),
        Arc::clone(&manageable_rewards),
        Arc::clone(&active_redemption_id),
        Arc::clone(&live),
        ui_tx.clone(),
        bin_dir(&config_dir),
        yt_dlp_path,
        mpv_path,
        engine.ffmpeg_path.clone(),
        effective_proxy,
        broadcaster_id.clone(),
        Arc::clone(&live_twitch),
        Arc::clone(&live_network),
        play_stop_rx,
    );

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
                        clip_hub.lock().unwrap().desired_volume = clamped;
                        live_twitch.lock().unwrap().player_volume = clamped;
                        live.update(|snap| snap.player_volume = clamped);
                        if let Some(ref tx) = *mpv_ctrl_slot.lock().unwrap() {
                            let _ = tx.send(MpvControl::SetVolume(clamped));
                        }
                        let _ = ui_tx.send(BotUiUpdate::VolumeChanged(clamped));
                    }
                    ControlCommand::MoveQueueItem { from, to } => {
                        let moved = {
                            let mut q = queue.lock().unwrap();
                            let ok = q.move_item(from, to);
                            if ok {
                                q.save(&queue_path);
                            }
                            ok
                        };
                        if moved {
                            let np = live.read().now_playing;
                            sync_ui_and_overlay(&queue, &live, &ui_tx, np);
                        }
                    }
                    ControlCommand::PromoteQueueItem(idx) => {
                        let moved = {
                            let mut q = queue.lock().unwrap();
                            let ok = q.promote_to_front(idx);
                            if ok {
                                q.save(&queue_path);
                            }
                            ok
                        };
                        if moved {
                            let np = live.read().now_playing;
                            sync_ui_and_overlay(&queue, &live, &ui_tx, np);
                        }
                    }
                    ControlCommand::ToggleQueueClosed => {
                        let now_closed = !queue_closed.load(Ordering::Relaxed);
                        queue_closed.store(now_closed, Ordering::Relaxed);
                        live.update(|snap| snap.queue_closed = now_closed);
                        let _ = ui_tx.send(BotUiUpdate::QueueClosed(now_closed));
                        let clip_on = clip_enabled.load(Ordering::Relaxed);
                        for (rid_opt, is_clip_rew) in
                            [(reward_id.as_deref(), false), (clip_reward_id.as_deref(), true)]
                        {
                            if let Some(rid) = rid_opt
                                && (!is_clip_rew || clip_on)
                                && manageable_rewards.lock().unwrap().contains(rid)
                            {
                                let _ = api
                                    .set_reward_paused(&auth, &broadcaster_id, rid, now_closed)
                                    .await;
                            }
                        }
                        let status_msg = if now_closed {
                            format!("Приём заказов закрыт (@{broadcaster_login}) — очередь доигрывает")
                        } else {
                            format!("Приём заказов открыт (@{broadcaster_login})")
                        };
                        let _ = ui_tx.send(BotUiUpdate::Status(status_msg));
                    }
                    ControlCommand::ReplayTrack { url, with_clip } => {
                        let effective_clip = with_clip && clip_enabled.load(Ordering::Relaxed);
                        let ctx = req_ctx.clone();
                        let login = broadcaster_login.clone();
                        tokio::spawn(async move {
                            handle_song_request(
                                ctx,
                                "streamer".to_string(),
                                login.clone(),
                                login,
                                url,
                                String::new(),
                                String::new(),
                                effective_clip,
                                true,
                                true,
                                true,
                            )
                            .await;
                        });
                    }
                    ControlCommand::ClearHistory => {
                        {
                            let mut h = history.lock().unwrap();
                            h.clear();
                            crate::player::queue::save_history(&history_path, &h);
                        }
                        let _ = ui_tx.send(BotUiUpdate::HistoryChanged(Vec::new()));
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
                            let np = live.read().now_playing;
                            sync_ui_and_overlay(&queue, &live, &ui_tx, np);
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
                        let np = live.read().now_playing;
                        sync_ui_and_overlay(&queue, &live, &ui_tx, np);
                    }
                    ControlCommand::AddManual(query) => {
                        let ctx = req_ctx.clone();
                        let login = broadcaster_login.clone();
                        tokio::spawn(async move {
                            handle_song_request(
                                ctx,
                                "streamer".to_string(),
                                login.clone(),
                                login,
                                query,
                                String::new(),
                                String::new(),
                                false,
                                true,
                                true,
                                true,
                            )
                            .await;
                        });
                    }
                    ControlCommand::BanCurrent => {
                        let url_opt = live.read().now_playing.map(|t| t.url);
                        if let Some(url) = url_opt {
                            let bans = {
                                let mut q = queue.lock().unwrap();
                                q.ban_url(url);
                                q.save_bans(&ban_path);
                                q.banned_urls_sorted()
                            };
                            let _ = ui_tx.send(BotUiUpdate::BanListChanged(bans));
                        }
                        if let Some(ref tx) = *mpv_ctrl_slot.lock().unwrap() {
                            let _ = tx.send(MpvControl::Skip);
                        }
                    }
                    ControlCommand::BanUrl(raw) => {
                        let normalized = parse_request_input(&raw, false)
                            .map(|p| p.target)
                            .unwrap_or_else(|_| raw.trim().to_string());
                        if !normalized.is_empty() {
                            let bans = {
                                let mut q = queue.lock().unwrap();
                                q.ban_url(normalized);
                                q.save_bans(&ban_path);
                                q.banned_urls_sorted()
                            };
                            let _ = ui_tx.send(BotUiUpdate::BanListChanged(bans));
                        }
                    }
                    ControlCommand::UnbanUrl(url) => {
                        let bans = {
                            let mut q = queue.lock().unwrap();
                            q.unban_url(&url);
                            q.save_bans(&ban_path);
                            q.banned_urls_sorted()
                        };
                        let _ = ui_tx.send(BotUiUpdate::BanListChanged(bans));
                    }
                    ControlCommand::ClearBans => {
                        let bans = {
                            let mut q = queue.lock().unwrap();
                            q.clear_bans();
                            q.save_bans(&ban_path);
                            q.banned_urls_sorted()
                        };
                        let _ = ui_tx.send(BotUiUpdate::BanListChanged(bans));
                    }
                    ControlCommand::ResetUserLimits => {
                        queue.lock().unwrap().reset_user_limits();
                        let _ = ui_tx.send(BotUiUpdate::Status(
                            "Счётчики лимитов и кулдауны сброшены".into(),
                        ));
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
                        let other_slot = if for_clip { &mut reward_id } else { &mut clip_reward_id };
                        if other_slot.as_deref() == Some(new_rid.as_str()) {
                            *other_slot = None;
                        }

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
                        queue
                            .lock()
                            .unwrap()
                            .update_limits(QueueLimits::from_twitch_config(&new_tc));
                        let new_norm = new_tc.normalize_volume;
                        let prev_norm = live_normalize.swap(new_norm, Ordering::Relaxed);
                        if prev_norm != new_norm
                            && let Some(ref tx) = *mpv_ctrl_slot.lock().unwrap()
                        {
                            let _ = tx.send(MpvControl::SetNormalize(new_norm));
                        }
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
                                red.user_login,
                                red.user_name,
                                red.user_input,
                                red.redemption_id,
                                red.reward_id,
                                with_clip,
                                false,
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
                                        msg.user_login,
                                        msg.user_name,
                                        query,
                                        String::new(),
                                        String::new(),
                                        effective_clip,
                                        false,
                                        msg.is_mod_or_broadcaster,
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
                                let reply = match live.read().now_playing {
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
    let still_paused = arbiter.is_paused_by_us().await;
    live.update(|snap| {
        snap.bot_running = false;
        snap.queue_closed = false;
        snap.now_playing = None;
        snap.paused_by_bot = still_paused;
        snap.player_paused = false;
        snap.elapsed_seconds = 0;
    });
    let _ = ui_tx.send(BotUiUpdate::QueueClosed(false));
    let _ = ui_tx.send(BotUiUpdate::Running(false));
    let _ = ui_tx.send(BotUiUpdate::Status("Бот остановлен (награда на паузе)".into()));
}
