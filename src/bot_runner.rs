//! End-to-end Twitch Song Request orchestrator:
//! EventSub WS (Channel Points + Chat `!sr`/`!skip`/`!queue`/`!song`) -> RU multi-source resolver
//! (with automatic Split-Proxy / built-in Userspace TLS-Split) -> headless `mpv` playback ->
//! deterministic background player pause/resume + automatic Channel Points refund on error.

use crate::config::{AppConfig, YoutubeTransportMode};
use crate::media::MediaController;
use crate::network::tls_split::TlsSplitProxy;
use crate::player::bins::{bin_dir, check_engine_status};
use crate::player::mpv::{play_track, PlayOptions, PlayOutcome};
use crate::player::queue::{QueueLimits, QueuedTrack, RequestQueue};
use crate::player::resolver::{parse_request_input, resolve_track, ResolveOptions};
use crate::triggers::twitch::api::TwitchApi;
use crate::triggers::twitch::auth::TwitchAuth;
use crate::triggers::twitch::eventsub::{
    run_eventsub_loop, TwitchEvent, SUB_CHAT_MESSAGE, SUB_REDEMPTION,
};
use crate::triggers::twitch::{parse_chat_command, ChatCommand};
use crate::web::{ControlCommand, LiveSnapshot, TrackSummary};

use serde_json::json;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, oneshot, Notify};
use tracing::{info, warn};

#[derive(Debug, Clone)]
pub enum BotUiUpdate {
    Status(String),
    Running(bool),
    QueueChanged {
        now_playing: String,
        queue_lines: Vec<String>,
    },
    BackgroundPaused(bool),
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Run the full Twitch Song Request bot until `stop_rx` is signaled.
#[allow(clippy::too_many_arguments)]
pub async fn run_twitch_bot(
    config: AppConfig,
    config_dir: PathBuf,
    media: Arc<tokio::sync::Mutex<MediaController>>,
    overlay_state: Arc<Mutex<LiveSnapshot>>,
    mut control_rx: mpsc::UnboundedReceiver<ControlCommand>,
    ui_tx: mpsc::UnboundedSender<BotUiUpdate>,
    mut stop_rx: oneshot::Receiver<()>,
) {
    let _ = ui_tx.send(BotUiUpdate::Running(true));
    let _ = ui_tx.send(BotUiUpdate::Status("Проверка токена Twitch и движка...".into()));

    // 1. Validate Twitch auth
    let token_path = config_dir.join("tokens.json");
    let auth = Arc::new(tokio::sync::Mutex::new(TwitchAuth::new(
        config.twitch.client_id.clone(),
        config.twitch.client_secret.clone(),
        token_path,
    )));

    let (access_token, broadcaster_id, broadcaster_login) = {
        let mut a = auth.lock().await;
        let token = match a.ensure_access_token().await {
            Ok(t) => t,
            Err(err) => {
                let _ = ui_tx.send(BotUiUpdate::Status(format!("Ошибка авторизации: {err}")));
                let _ = ui_tx.send(BotUiUpdate::Running(false));
                return;
            }
        };
        let stored = a.stored().cloned().unwrap();
        (token, stored.user_id, stored.login)
    };

    // 2. Check mpv / yt-dlp availability
    let engine = check_engine_status(&config_dir).await;
    let (Some(yt_dlp_path), Some(mpv_path)) =
        (engine.yt_dlp_path.clone(), engine.mpv_path.clone())
    else {
        let _ = ui_tx.send(BotUiUpdate::Status(format!(
            "Движок не готов ({}). Нажмите «Установить / обновить движок».",
            engine.summary()
        )));
        let _ = ui_tx.send(BotUiUpdate::Running(false));
        return;
    };

    // 3. Start built-in Userspace TLS-Split proxy if configured for Auto / UserspaceTlsSplit
    let split_proxy = match config.network.youtube_transport {
        YoutubeTransportMode::UserspaceTlsSplit
        | YoutubeTransportMode::Auto if config.network.proxy_url.trim().is_empty() => {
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
            let p = config.network.proxy_url.trim();
            (!p.is_empty()).then(|| p.to_string())
        }
        YoutubeTransportMode::UserspaceTlsSplit => split_proxy.as_ref().map(|p| p.socks5h_url()),
        YoutubeTransportMode::Auto => {
            let p = config.network.proxy_url.trim();
            if !p.is_empty() {
                Some(p.to_string())
            } else {
                split_proxy.as_ref().map(|s| s.socks5h_url())
            }
        }
    };

    let api = Arc::new(TwitchApi::new(config.twitch.client_id.clone()));

    // 4. Ensure Channel Points reward (best-effort; chat `!sr` still works if account cannot create rewards)
    let reward_id = if config.twitch.enable_channel_points {
        match api
            .ensure_reward(
                &access_token,
                &broadcaster_id,
                &config.twitch.reward_title,
                config.twitch.reward_cost,
                "Ссылка (YouTube / VK Video / Rutube / SoundCloud) или название трека",
            )
            .await
        {
            Ok(id) => Some(id),
            Err(err) => {
                warn!("Награда за баллы недоступна ({err}); чат-команды !sr продолжат работать.");
                None
            }
        }
    } else {
        None
    };

    // 5. Queue + playback loop
    let queue_path = config_dir.join("queue.json");
    let limits = QueueLimits {
        max_queue_size: config.twitch.max_queue_size,
        max_per_user: config.twitch.max_per_user,
        user_cooldown_seconds: config.twitch.user_cooldown_seconds,
        max_track_seconds: config.twitch.max_track_seconds,
    };
    let queue = Arc::new(Mutex::new(RequestQueue::load(&queue_path, limits)));
    let wake_player = Arc::new(Notify::new());
    let skip_slot: Arc<Mutex<Option<oneshot::Sender<()>>>> = Arc::new(Mutex::new(None));
    let (play_stop_tx, mut play_stop_rx) = oneshot::channel::<()>();

    // Mark bot running in overlay snapshot
    {
        let mut snap = overlay_state.lock().unwrap();
        snap.bot_running = true;
    }

    let sync_ui_and_overlay = {
        let queue = Arc::clone(&queue);
        let overlay_state = Arc::clone(&overlay_state);
        let ui_tx = ui_tx.clone();
        move |now_playing: Option<TrackSummary>| {
            let items: Vec<TrackSummary> = queue
                .lock()
                .unwrap()
                .items()
                .iter()
                .map(|t| TrackSummary {
                    title: t.title.clone(),
                    requester: t.requester_name.clone(),
                    provider: t.provider.clone(),
                    duration_seconds: t.duration_seconds,
                })
                .collect();

            let queue_lines: Vec<String> = items
                .iter()
                .enumerate()
                .map(|(i, t)| format!("#{} {} — {}", i + 1, t.title, t.requester))
                .collect();

            let np_text = now_playing
                .as_ref()
                .map(|t| format!("▶ {} ({})", t.title, t.requester))
                .unwrap_or_else(|| "Ничего не играет".to_string());

            {
                let mut snap = overlay_state.lock().unwrap();
                snap.now_playing = now_playing;
                snap.queue = items;
            }
            let _ = ui_tx.send(BotUiUpdate::QueueChanged {
                now_playing: np_text,
                queue_lines,
            });
        }
    };

    sync_ui_and_overlay(None);

    // Spawn playback task
    let playback_task = {
        let queue = Arc::clone(&queue);
        let queue_path = queue_path.clone();
        let wake_player = Arc::clone(&wake_player);
        let skip_slot = Arc::clone(&skip_slot);
        let media = Arc::clone(&media);
        let api = Arc::clone(&api);
        let auth = Arc::clone(&auth);
        let overlay_state = Arc::clone(&overlay_state);
        let ui_tx = ui_tx.clone();
        let sync = sync_ui_and_overlay.clone();
        let bdir = bin_dir(&config_dir);
        let yt_dlp_path = yt_dlp_path.clone();
        let effective_proxy = effective_proxy.clone();
        let broadcaster_id = broadcaster_id.clone();
        let preferred_player = config.media.selected_player_id.clone();
        let cookies_browser = config.network.cookies_browser.clone();
        let force_ipv4 = config.network.force_ipv4;
        let announce = config.twitch.announce_in_chat;
        let auto_refund = config.twitch.auto_refund_on_error;
        let volume = config.twitch.player_volume;

        tokio::spawn(async move {
            let mut paused_player_id: Option<String> = None;

            loop {
                let next_track = queue.lock().unwrap().pop_next();
                let Some(track) = next_track else {
                    if let Some(pid) = paused_player_id.take() {
                        // Brief debounce before resuming background music
                        tokio::select! {
                            _ = &mut play_stop_rx => {
                                media.lock().await.resume(&pid).await;
                                break;
                            }
                            _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                        }
                        if !queue.lock().unwrap().is_empty() {
                            paused_player_id = Some(pid);
                            continue;
                        }
                        media.lock().await.resume(&pid).await;
                        overlay_state.lock().unwrap().paused_by_bot = false;
                        let _ = ui_tx.send(BotUiUpdate::BackgroundPaused(false));
                        sync(None);
                    }

                    tokio::select! {
                        _ = &mut play_stop_rx => break,
                        _ = wake_player.notified() => continue,
                    }
                };

                queue.lock().unwrap().save(&queue_path);

                // Deterministically pause background player if it is playing
                if paused_player_id.is_none() {
                    let paused = media.lock().await.pause_if_playing(&preferred_player).await;
                    if let Some(pid) = paused {
                        paused_player_id = Some(pid);
                        overlay_state.lock().unwrap().paused_by_bot = true;
                        let _ = ui_tx.send(BotUiUpdate::BackgroundPaused(true));
                    }
                }

                sync(Some(TrackSummary {
                    title: track.title.clone(),
                    requester: track.requester_name.clone(),
                    provider: track.provider.clone(),
                    duration_seconds: track.duration_seconds,
                }));

                if announce && let Ok(tok) = auth.lock().await.ensure_access_token().await {
                    api.send_chat_message(
                        &tok,
                        &broadcaster_id,
                        &broadcaster_id,
                        &format!(
                            "▶ Сейчас играет: {} (заказ от {})",
                            track.title, track.requester_name
                        ),
                    )
                    .await;
                }

                let (skip_tx, skip_rx) = oneshot::channel();
                *skip_slot.lock().unwrap() = Some(skip_tx);

                let play_opts = PlayOptions {
                    mpv_path: &mpv_path,
                    yt_dlp_path: &yt_dlp_path,
                    bin_dir: &bdir,
                    url: &track.url,
                    title: &track.title,
                    requires_proxy: track.requires_proxy,
                    proxy_url: effective_proxy.as_deref(),
                    force_ipv4,
                    cookies_browser: (!cookies_browser.is_empty()).then_some(cookies_browser.as_str()),
                    volume,
                };

                let result = tokio::select! {
                    _ = &mut play_stop_rx => {
                        if let Some(tx) = skip_slot.lock().unwrap().take() {
                            let _ = tx.send(());
                        }
                        if let Some(pid) = paused_player_id.take() {
                            media.lock().await.resume(&pid).await;
                        }
                        break;
                    }
                    res = play_track(&play_opts, skip_rx) => res,
                };
                *skip_slot.lock().unwrap() = None;

                match result {
                    Ok(PlayOutcome::Finished | PlayOutcome::Skipped) => {
                        if !track.redemption_id.is_empty()
                            && let Ok(tok) = auth.lock().await.ensure_access_token().await
                        {
                            let _ = api
                                .update_redemption(
                                    &tok,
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
                        if auto_refund
                            && !track.redemption_id.is_empty()
                            && let Ok(tok) = auth.lock().await.ensure_access_token().await
                        {
                            let _ = api
                                .update_redemption(
                                    &tok,
                                    &broadcaster_id,
                                    &track.reward_id,
                                    &track.redemption_id,
                                    "CANCELED",
                                )
                                .await;
                        }
                        if announce && let Ok(tok) = auth.lock().await.ensure_access_token().await {
                            api.send_chat_message(
                                &tok,
                                &broadcaster_id,
                                &broadcaster_id,
                                &format!("↩ @{}, не удалось проиграть трек: {err}", track.requester_name),
                            )
                            .await;
                        }
                    }
                }

                sync(None);
            }
        })
    };

    // Wake player immediately if persisted queue had tracks
    if !queue.lock().unwrap().is_empty() {
        wake_player.notify_one();
    }

    // 6. Start EventSub WebSocket loop
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let (es_stop_tx, es_stop_rx) = oneshot::channel();
    tokio::spawn(run_eventsub_loop(ev_tx, es_stop_rx));

    let _ = ui_tx.send(BotUiUpdate::Status(format!(
        "Бот запущен для @{broadcaster_login} — ожидание заказов"
    )));

    let bdir = bin_dir(&config_dir);

    loop {
        tokio::select! {
            _ = &mut stop_rx => {
                info!("Остановка Twitch-бота по запросу пользователя.");
                break;
            }
            Some(cmd) = control_rx.recv() => {
                match cmd {
                    ControlCommand::Skip => {
                        if let Some(tx) = skip_slot.lock().unwrap().take() {
                            let _ = tx.send(());
                        }
                    }
                    ControlCommand::ClearQueue => {
                        queue.lock().unwrap().clear();
                        queue.lock().unwrap().save(&queue_path);
                        let np = overlay_state.lock().unwrap().now_playing.clone();
                        sync_ui_and_overlay(np);
                    }
                }
            }
            Some(ev) = ev_rx.recv() => {
                match ev {
                    TwitchEvent::SessionWelcome { session_id, is_reconnect } => {
                        if !is_reconnect && let Ok(tok) = auth.lock().await.ensure_access_token().await {
                            if let Some(ref rid) = reward_id {
                                let _ = api.create_eventsub_subscription(
                                    &tok,
                                    SUB_REDEMPTION,
                                    "1",
                                    json!({ "broadcaster_user_id": broadcaster_id, "reward_id": rid }),
                                    &session_id,
                                ).await;
                            }
                            if config.twitch.enable_chat_commands {
                                let _ = api.create_eventsub_subscription(
                                    &tok,
                                    SUB_CHAT_MESSAGE,
                                    "1",
                                    json!({ "broadcaster_user_id": broadcaster_id, "user_id": broadcaster_id }),
                                    &session_id,
                                ).await;
                            }
                        }
                        let _ = ui_tx.send(BotUiUpdate::Status(format!(
                            "Подключено к Twitch (@{broadcaster_login})"
                        )));
                    }
                    TwitchEvent::Redemption(red) => {
                        if let Some(ref expected_rid) = reward_id && &red.reward_id != expected_rid {
                            continue;
                        }
                        handle_song_request(
                            &config,
                            &yt_dlp_path,
                            &bdir,
                            effective_proxy.as_deref(),
                            &api,
                            &auth,
                            &broadcaster_id,
                            &queue,
                            &queue_path,
                            &wake_player,
                            &red.user_id,
                            &red.user_name,
                            &red.user_input,
                            &red.redemption_id,
                            &red.reward_id,
                        ).await;
                        let np = overlay_state.lock().unwrap().now_playing.clone();
                        sync_ui_and_overlay(np);
                    }
                    TwitchEvent::ChatMessage(msg) => {
                        if !config.twitch.enable_chat_commands {
                            continue;
                        }
                        let Some(cmd) = parse_chat_command(&msg.text) else { continue };
                        match cmd {
                            ChatCommand::SongRequest(query) => {
                                handle_song_request(
                                    &config,
                                    &yt_dlp_path,
                                    &bdir,
                                    effective_proxy.as_deref(),
                                    &api,
                                    &auth,
                                    &broadcaster_id,
                                    &queue,
                                    &queue_path,
                                    &wake_player,
                                    &msg.user_id,
                                    &msg.user_name,
                                    &query,
                                    "",
                                    "",
                                ).await;
                                let np = overlay_state.lock().unwrap().now_playing.clone();
                                sync_ui_and_overlay(np);
                            }
                            ChatCommand::Skip if msg.is_mod_or_broadcaster => {
                                if let Some(tx) = skip_slot.lock().unwrap().take() {
                                    let _ = tx.send(());
                                }
                            }
                            ChatCommand::NowPlaying => {
                                let reply = match overlay_state.lock().unwrap().now_playing.clone() {
                                    Some(t) => format!("🎵 Сейчас играет: {} (заказал {})", t.title, t.requester),
                                    None => "Сейчас играет фоновая музыка.".to_string(),
                                };
                                if let Ok(tok) = auth.lock().await.ensure_access_token().await {
                                    api.send_chat_message(&tok, &broadcaster_id, &broadcaster_id, &reply).await;
                                }
                            }
                            ChatCommand::Queue => {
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
                                if let Ok(tok) = auth.lock().await.ensure_access_token().await {
                                    api.send_chat_message(&tok, &broadcaster_id, &broadcaster_id, &reply).await;
                                }
                            }
                            ChatCommand::Skip => {}
                        }
                    }
                    TwitchEvent::Revoked { sub_type, status } => {
                        warn!("EventSub подписка отозвана: {sub_type} ({status})");
                    }
                    TwitchEvent::Disconnected { reason } => {
                        let _ = ui_tx.send(BotUiUpdate::Status(format!("Twitch: {reason}")));
                    }
                }
            }
        }
    }

    let _ = es_stop_tx.send(());
    let _ = play_stop_tx.send(());
    let _ = playback_task.await;
    if let Some(p) = split_proxy {
        p.stop();
    }
    {
        let mut snap = overlay_state.lock().unwrap();
        snap.bot_running = false;
        snap.now_playing = None;
        snap.paused_by_bot = false;
    }
    let _ = ui_tx.send(BotUiUpdate::Running(false));
    let _ = ui_tx.send(BotUiUpdate::Status("Бот остановлен".into()));
}

#[allow(clippy::too_many_arguments)]
async fn handle_song_request(
    config: &AppConfig,
    yt_dlp_path: &str,
    bin_dir: &std::path::Path,
    effective_proxy: Option<&str>,
    api: &TwitchApi,
    auth: &tokio::sync::Mutex<TwitchAuth>,
    broadcaster_id: &str,
    queue: &Mutex<RequestQueue>,
    queue_path: &std::path::Path,
    wake_player: &Notify,
    user_id: &str,
    user_name: &str,
    input: &str,
    redemption_id: &str,
    reward_id: &str,
) {
    let refund_or_reply = |reason: String| {
        let announce = config.twitch.announce_in_chat;
        let auto_refund = config.twitch.auto_refund_on_error;
        let red_id = redemption_id.to_string();
        let rew_id = reward_id.to_string();
        let uname = user_name.to_string();
        async move {
            if let Ok(tok) = auth.lock().await.ensure_access_token().await {
                if auto_refund && !red_id.is_empty() {
                    let _ = api
                        .update_redemption(&tok, broadcaster_id, &rew_id, &red_id, "CANCELED")
                        .await;
                }
                if announce {
                    let prefix = if !red_id.is_empty() && auto_refund {
                        "↩ Баллы возвращены: "
                    } else {
                        "✗ "
                    };
                    api.send_chat_message(
                        &tok,
                        broadcaster_id,
                        broadcaster_id,
                        &format!("@{uname}, {prefix}{reason}"),
                    )
                    .await;
                }
            }
        }
    };

    let parsed = match parse_request_input(input, config.twitch.allow_text_search) {
        Ok(p) => p,
        Err(reason) => {
            refund_or_reply(reason).await;
            return;
        }
    };

    let check = queue.lock().unwrap().can_add(user_id, &parsed.target);
    if let Err(reason) = check {
        refund_or_reply(reason).await;
        return;
    }

    let opts = ResolveOptions {
        yt_dlp_path,
        bin_dir,
        proxy_url: effective_proxy,
        force_ipv4: config.network.force_ipv4,
        cookies_browser: (!config.network.cookies_browser.is_empty())
            .then_some(config.network.cookies_browser.as_str()),
        timeout_secs: 25,
    };

    let resolved = match resolve_track(&parsed, &opts).await {
        Ok(t) => t,
        Err(reason) => {
            refund_or_reply(reason).await;
            return;
        }
    };

    let max_secs = config.twitch.max_track_seconds;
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

    let pos = {
        let mut q = queue.lock().unwrap();
        let pos = q.push(QueuedTrack {
            title: resolved.title.clone(),
            url: resolved.url,
            duration_seconds: resolved.duration_seconds,
            provider: resolved.provider.label().to_string(),
            requires_proxy: resolved.provider.requires_proxy(),
            requester_id: user_id.to_string(),
            requester_name: user_name.to_string(),
            redemption_id: redemption_id.to_string(),
            reward_id: reward_id.to_string(),
            redeemed_at: now_unix(),
        });
        q.save(queue_path);
        pos
    };

    wake_player.notify_one();

    if config.twitch.announce_in_chat
        && let Ok(tok) = auth.lock().await.ensure_access_token().await
    {
        api.send_chat_message(
            &tok,
            broadcaster_id,
            broadcaster_id,
            &format!(
                "✅ {user_name} заказал: {} ({}, позиция #{pos})",
                resolved.title,
                resolved.provider.label()
            ),
        )
        .await;
    }
}
