//! Native Rust + Slint entry point for TMSbot.

#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod app;
mod bot;
mod config;
mod logging;
mod media;
mod network;
mod player;
mod state;
mod triggers;
mod web;

use crate::app::icon::{
    build_tray_icon_image, cookie_browser_to_index, format_mmss, COOKIE_BROWSERS,
};
use crate::app::instance::{
    focus_existing_instance, notify_already_running, SingleInstanceLock,
};
use crate::app::updater::{check_for_updates, RELEASES_PAGE_URL};
use crate::bot::{run_twitch_bot, BotUiUpdate};
use crate::config::{AppConfig, YoutubeTransportMode};
use crate::logging::{RotatingFileWriter, DEFAULT_MAX_LOG_BYTES};
use crate::media::arbiter::{AudioLease, BackgroundAudioArbiter};
use crate::media::{MediaController, PlayerSession};
use crate::player::bins::{check_engine_status, download_or_update_engine};
use crate::player::queue::{load_ban_list, load_history, save_ban_list, HistoryEntry};
use crate::player::resolver::parse_request_input;
use crate::state::{PauseAction, PauseGuard};
use crate::triggers::obs_ws::{run_obs_session, ObsEvent};
use crate::triggers::twitch::api::{CustomReward, TwitchApi, DEFAULT_REWARD_PROMPT};
use crate::triggers::twitch::auth::{effective_client_id, PkceAuthSession, TwitchAuth};
use crate::triggers::twitch::{
    is_builtin_tester, normalize_clip_command, normalize_command, normalize_login,
};
use crate::web::{
    start_web_server, ClipHub, ControlCommand, PendingOAuthSlot, SharedLiveState, WebState,
};

use slint::{CloseRequestResponse, ComponentHandle, ModelRc, SharedString, VecModel};
use std::collections::HashMap;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tracing::{info, warn};
use tracing_subscriber::fmt::writer::MakeWriterExt;

slint::include_modules!();

struct SharedRuntime {
    config: AppConfig,
    players: Vec<PlayerSession>,
    obs_sources: Vec<String>,
    channel_rewards: Vec<CustomReward>,
    banned_urls: Vec<String>,
    history: Vec<HistoryEntry>,
    update_release_url: Option<String>,
    obs_stop_tx: Option<oneshot::Sender<()>>,
    bot_stop_tx: Option<oneshot::Sender<()>>,
    bot_task: Option<tokio::task::JoinHandle<()>>,
    bot_cmd_tx: Option<mpsc::UnboundedSender<ControlCommand>>,
    guard: PauseGuard,
    last_meter_ui_update: Instant,
}

fn build_history_rows(entries: &[HistoryEntry]) -> Vec<HistoryRow> {
    entries
        .iter()
        .map(|h| {
            let kind = if h.with_clip { "Клип · " } else { "" };
            let dur = h
                .duration_seconds
                .map(|s| format!(" · {}", format_mmss(s)))
                .unwrap_or_default();
            HistoryRow {
                title: h.title.clone().into(),
                meta: format!("@{} · {}{}{}", h.requester_name, kind, h.provider, dur).into(),
            }
        })
        .collect()
}

fn build_reward_rows(
    rewards: &[CustomReward],
    selected_audio_id: &str,
    selected_clip_id: &str,
) -> Vec<RewardRow> {
    rewards
        .iter()
        .map(|r| RewardRow {
            id: r.id.clone().into(),
            title: r.title.clone().into(),
            cost: r.cost.to_string().into(),
            manageable: r.is_manageable,
            enabled: r.is_enabled,
            paused: r.is_paused,
            selected: !selected_audio_id.is_empty() && r.id == selected_audio_id,
            selected_clip: !selected_clip_id.is_empty() && r.id == selected_clip_id,
            needs_input: r.is_user_input_required,
        })
        .collect()
}

/// Gracefully signal OBS & Bot tasks to stop, flush config, and wait briefly for Twitch reward auto-pause cleanup.
fn graceful_shutdown(
    rt: &tokio::runtime::Runtime,
    shared: &Arc<Mutex<SharedRuntime>>,
    config_path: &Path,
) {
    let bot_handle = {
        let mut st = shared.lock().unwrap();
        let _ = st.config.save(config_path);
        if let Some(tx) = st.obs_stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(tx) = st.bot_stop_tx.take() {
            let _ = tx.send(());
        }
        st.bot_cmd_tx = None;
        st.bot_task.take()
    };

    if let Some(handle) = bot_handle {
        rt.block_on(async {
            let _ = tokio::time::timeout(Duration::from_secs(4), handle).await;
        });
    }
}

fn main() -> Result<(), slint::PlatformError> {
    let config_dir = AppConfig::default_config_dir();
    let config_path = AppConfig::default_config_path();
    let state_file = config_dir.join("paused_by_us.json");
    let token_path = config_dir.join("tokens.json");
    let ban_path = config_dir.join("banned.json");
    let history_path = config_dir.join("history.json");
    let lock_path = config_dir.join("tmsbot.lock");
    let log_path = config_dir.join("logs").join("tmsbot.log");

    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "tmsbot=info".into());
    if let Ok(file_writer) = RotatingFileWriter::new(&log_path, DEFAULT_MAX_LOG_BYTES) {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .with_ansi(false)
            .with_writer(std::io::stderr.and(file_writer))
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .init();
    }

    let rt = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("Failed to start Tokio runtime"),
    );

    let cfg = AppConfig::load_or_default(&config_path);

    // Atomic single-instance guard: eliminates TOCTOU races and skips HTTP probe on cold start
    let _instance_lock = match SingleInstanceLock::try_acquire(&lock_path) {
        Some(lock) => lock,
        None => {
            for attempt in 0..3 {
                if focus_existing_instance(&rt, cfg.http_port) {
                    break;
                }
                if attempt < 2 {
                    std::thread::sleep(Duration::from_millis(250));
                }
            }
            notify_already_running();
            return Ok(());
        }
    };

    let arbiter = Arc::new(BackgroundAudioArbiter::new(
        MediaController::new(
            cfg.media.kopuzctl_path.clone(),
            cfg.media.smooth_fade,
            cfg.media.fade_duration_ms,
        ),
        state_file.clone(),
        cfg.media.selected_player_id.clone(),
    ));

    // Fail-open recovery if previous run exited while background music was paused
    if let Some(prev_player) = PauseGuard::check_fail_open_recovery(&state_file) {
        warn!("Обнаружен незакрытый флаг паузы для '{prev_player}' — возобновляю музыку.");
        let arbiter_clone = Arc::clone(&arbiter);
        rt.spawn(async move {
            arbiter_clone.resume_raw(&prev_player).await;
        });
    }

    let guard = PauseGuard::new(
        cfg.obs.trigger_db,
        cfg.obs.release_db,
        Duration::from_secs_f32(cfg.obs.release_delay_sec),
        state_file,
    );

    let initial_bans = load_ban_list(&ban_path);
    let initial_history = load_history(&history_path);
    let shared = Arc::new(Mutex::new(SharedRuntime {
        config: cfg.clone(),
        players: Vec::new(),
        obs_sources: Vec::new(),
        channel_rewards: Vec::new(),
        banned_urls: initial_bans.clone(),
        history: initial_history.clone(),
        update_release_url: None,
        obs_stop_tx: None,
        bot_stop_tx: None,
        bot_task: None,
        bot_cmd_tx: None,
        guard,
        last_meter_ui_update: Instant::now() - Duration::from_secs(1),
    }));

    // Local HTTP server: OAuth PKCE callback + OBS Custom Dock + Now Playing Overlay + Clip Player + SSE
    let overlay_state = Arc::new(SharedLiveState::new());
    overlay_state.update(|snap| {
        snap.player_volume = cfg.twitch.player_volume.clamp(5, 100);
    });
    let clip_hub = Arc::new(Mutex::new(ClipHub::new(
        cfg.twitch.clip_enabled,
        cfg.twitch.player_volume,
    )));
    let oauth_slot: PendingOAuthSlot = Arc::new(Mutex::new(None));
    let (web_cmd_tx, mut web_cmd_rx) = mpsc::unbounded_channel();
    let (focus_tx, mut focus_rx) = mpsc::unbounded_channel::<()>();
    {
        let shared_bridge = Arc::clone(&shared);
        rt.spawn(async move {
            while let Some(cmd) = web_cmd_rx.recv().await {
                if let Some(ref tx) = shared_bridge.lock().unwrap().bot_cmd_tx {
                    let _ = tx.send(cmd);
                }
            }
        });
    }
    let (bind_status_tx, bind_status_rx) = oneshot::channel::<Result<(), String>>();
    {
        let port = cfg.http_port;
        let state = WebState {
            live: Arc::clone(&overlay_state),
            clip_hub: Arc::clone(&clip_hub),
            cmd_tx: web_cmd_tx.clone(),
            focus_tx,
            oauth_slot: Arc::clone(&oauth_slot),
            direct_http: WebState::build_direct_http(),
            direct_http_v4: WebState::build_direct_http_v4(),
            proxy_http_cache: Arc::new(Mutex::new(HashMap::new())),
        };
        rt.spawn(start_web_server(port, state, bind_status_tx));
    }

    let ui = AppWindow::new()?;
    let tray = AppTray::new()?;
    let app_icon = build_tray_icon_image();
    tray.set_tray_icon_image(app_icon.clone());
    ui.set_window_icon(app_icon);

    // Surface HTTP port conflict warning in UI if 127.0.0.1:{http_port} is taken
    {
        let ui_weak = ui.as_weak();
        rt.spawn(async move {
            if let Ok(Err(msg)) = bind_status_rx.await {
                let ui_w = ui_weak.clone();
                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_w.upgrade() {
                        ui.set_bot_status_text(msg.clone().into());
                        ui.set_status_text(msg.into());
                    }
                });
            }
        });
    }

    // Restore window when a second launch signals `/api/focus`
    {
        let ui_weak = ui.as_weak();
        rt.spawn(async move {
            while focus_rx.recv().await.is_some() {
                let ui_w = ui_weak.clone();
                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_w.upgrade() {
                        let _ = ui.show();
                    }
                });
            }
        });
    }

    // Hydrate UI from saved config
    ui.set_app_version(env!("CARGO_PKG_VERSION").into());
    ui.set_smooth_fade_enabled(cfg.media.smooth_fade);
    ui.set_minimize_to_tray(cfg.minimize_to_tray);
    ui.set_obs_host(cfg.obs.host.clone().into());
    ui.set_obs_port(cfg.obs.port.to_string().into());
    ui.set_obs_password(cfg.obs.password.clone().into());
    ui.set_obs_auto_connect(cfg.obs.auto_connect);
    ui.set_trigger_db(cfg.obs.trigger_db);
    ui.set_release_db(cfg.obs.release_db);
    ui.set_release_delay_sec(cfg.obs.release_delay_sec);
    ui.set_youtube_transport_index(cfg.network.youtube_transport.to_index());
    ui.set_custom_proxy_url(cfg.network.proxy_url.clone().into());
    ui.set_cookies_browser_index(cookie_browser_to_index(&cfg.network.cookies_browser));
    ui.set_cookies_file_path(cfg.network.cookies_file.clone().into());

    ui.set_twitch_client_id(cfg.twitch.client_id.clone().into());
    ui.set_reward_title(cfg.twitch.reward_title.clone().into());
    ui.set_reward_cost(cfg.twitch.reward_cost.to_string().into());
    ui.set_clip_reward_title(cfg.twitch.clip_reward_title.clone().into());
    ui.set_clip_reward_cost(cfg.twitch.clip_reward_cost.to_string().into());
    ui.set_max_track_min((cfg.twitch.max_track_seconds / 60).to_string().into());
    ui.set_min_track_sec(cfg.twitch.min_track_seconds.to_string().into());
    ui.set_user_cooldown_sec(cfg.twitch.user_cooldown_seconds.to_string().into());
    ui.set_global_cooldown_sec(cfg.twitch.global_cooldown_seconds.to_string().into());
    ui.set_dedup_window_min(cfg.twitch.dedup_window_minutes.to_string().into());
    ui.set_max_queue_size(cfg.twitch.max_queue_size.to_string().into());
    ui.set_max_per_user(cfg.twitch.max_per_user.to_string().into());
    ui.set_count_active_track_in_user_limit(cfg.twitch.count_active_track_in_user_limit);
    ui.set_max_per_user_window(cfg.twitch.max_per_user_window.to_string().into());
    ui.set_user_limit_window_min(cfg.twitch.user_limit_window_minutes.to_string().into());
    ui.set_whitelist_bypasses_limits(cfg.twitch.whitelist_bypasses_limits);
    ui.set_mods_bypass_limits(cfg.twitch.mods_bypass_limits);
    ui.set_min_youtube_views(cfg.twitch.min_youtube_views.to_string().into());
    ui.set_block_age_restricted(cfg.twitch.block_age_restricted);
    ui.set_block_youtube_shorts(cfg.twitch.block_youtube_shorts);
    ui.set_allow_youtube(cfg.twitch.allow_youtube);
    ui.set_allow_vk_video(cfg.twitch.allow_vk_video);
    ui.set_allow_rutube(cfg.twitch.allow_rutube);
    ui.set_allow_soundcloud(cfg.twitch.allow_soundcloud);
    ui.set_stop_word_items(ModelRc::from(Rc::new(VecModel::from(
        cfg.twitch
            .stop_words
            .iter()
            .map(|w| SharedString::from(w.as_str()))
            .collect::<Vec<_>>(),
    ))));
    ui.set_banned_user_items(ModelRc::from(Rc::new(VecModel::from(
        cfg.twitch
            .banned_users
            .iter()
            .map(|u| SharedString::from(u.as_str()))
            .collect::<Vec<_>>(),
    ))));
    ui.set_banned_items(ModelRc::from(Rc::new(VecModel::from(
        initial_bans
            .iter()
            .map(|u| SharedString::from(u.as_str()))
            .collect::<Vec<_>>(),
    ))));
    ui.set_enable_channel_points(cfg.twitch.enable_channel_points);
    ui.set_auto_pause_reward(cfg.twitch.auto_pause_reward);
    ui.set_enable_chat_commands(cfg.twitch.enable_chat_commands);
    ui.set_sr_command(normalize_command(&cfg.twitch.sr_command).into());
    ui.set_sr_clip_command(normalize_clip_command(&cfg.twitch.sr_clip_command).into());
    ui.set_sr_whitelist_only(cfg.twitch.sr_whitelist_only);
    ui.set_sr_whitelist_items(ModelRc::from(Rc::new(VecModel::from(
        cfg.twitch
            .sr_whitelist
            .iter()
            .map(|u| SharedString::from(u.as_str()))
            .collect::<Vec<_>>(),
    ))));
    ui.set_allow_text_search(cfg.twitch.allow_text_search);
    ui.set_auto_refund_on_error(cfg.twitch.auto_refund_on_error);
    ui.set_non_verbose_mode(!cfg.twitch.announce_in_chat);
    ui.set_player_volume(cfg.twitch.player_volume as f32);
    ui.set_normalize_volume(cfg.twitch.normalize_volume);
    ui.set_history_items(ModelRc::from(Rc::new(VecModel::from(build_history_rows(
        &initial_history,
    )))));
    ui.set_clip_enabled(cfg.twitch.clip_enabled);
    ui.set_dock_url_text(format!("http://localhost:{}/dock", cfg.http_port).into());
    ui.set_overlay_url_text(format!("http://localhost:{}/overlay", cfg.http_port).into());
    ui.set_clip_url_text(format!("http://localhost:{}/clip", cfg.http_port).into());

    // Lightweight heartbeat observer for OBS Browser Source `/clip` connection badge
    {
        let clip_hub_obs = Arc::clone(&clip_hub);
        let ui_weak = ui.as_weak();
        rt.spawn(async move {
            let mut last_connected = false;
            let mut tick = tokio::time::interval(Duration::from_secs(2));
            loop {
                tick.tick().await;
                let connected = clip_hub_obs.lock().unwrap().is_client_connected();
                if connected != last_connected {
                    last_connected = connected;
                    let ui_w = ui_weak.clone();
                    let _ = slint::invoke_from_event_loop(move || {
                        if let Some(ui) = ui_w.upgrade() {
                            ui.set_clip_client_connected(connected);
                        }
                    });
                }
            }
        });
    }

    // Single shared TwitchAuth + TwitchApi across the entire app (prevents refresh_token rotation races)
    let twitch_auth = Arc::new(tokio::sync::Mutex::new(TwitchAuth::new(
        cfg.twitch.client_id.clone(),
        cfg.twitch.client_secret.clone(),
        token_path,
    )));
    let twitch_api = Arc::new(TwitchApi::new());
    let settings_save_gen = Arc::new(AtomicU64::new(0));

    // Check existing stored Twitch token
    let initial_logged_in = {
        let auth = rt.block_on(twitch_auth.lock());
        if let Some(stored) = auth.stored() {
            if auth.has_matching_client() {
                ui.set_twitch_logged_in(true);
                ui.set_twitch_account_text(format!("@{}", stored.login).into());
                ui.set_bot_status_text("Авторизован — нажмите «Запустить плеер»".into());
                true
            } else {
                ui.set_bot_status_text(
                    "Client ID изменился — нажмите «Войти через Twitch» заново".into(),
                );
                false
            }
        } else {
            false
        }
    };

    // Helper: fetch full list of Channel Points rewards from Twitch Helix
    let trigger_refresh_rewards = {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let twitch_auth = Arc::clone(&twitch_auth);
        let twitch_api = Arc::clone(&twitch_api);
        let ui_weak = ui.as_weak();
        move || {
            let selected_id = shared.lock().unwrap().config.twitch.managed_reward_id.clone();

            let _ = slint::invoke_from_event_loop({
                let ui_weak = ui_weak.clone();
                move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_rewards_loading(true);
                    }
                }
            });

            let shared = Arc::clone(&shared);
            let auth = Arc::clone(&twitch_auth);
            let api = Arc::clone(&twitch_api);
            let ui_weak = ui_weak.clone();
            rt.spawn(async move {
                let broadcaster_id = {
                    let a = auth.lock().await;
                    if !a.has_matching_client() {
                        None
                    } else {
                        a.stored().map(|s| s.user_id.clone())
                    }
                };

                let result = match broadcaster_id {
                    Some(bid) => api.list_all_rewards(&auth, &bid).await,
                    None => Ok(Vec::new()),
                };

                match result {
                    Ok(rewards) => {
                        let rows = {
                            let mut st = shared.lock().unwrap();
                            st.channel_rewards = rewards.clone();
                            let active_audio = if !st.config.twitch.managed_reward_id.is_empty() {
                                st.config.twitch.managed_reward_id.clone()
                            } else {
                                selected_id
                            };
                            let active_clip = st.config.twitch.clip_reward_id.clone();
                            build_reward_rows(&rewards, &active_audio, &active_clip)
                        };
                        let _ = slint::invoke_from_event_loop(move || {
                            if let Some(ui) = ui_weak.upgrade() {
                                ui.set_rewards_loading(false);
                                ui.set_channel_rewards(ModelRc::from(Rc::new(VecModel::from(
                                    rows,
                                ))));
                            }
                        });
                    }
                    Err(err) => {
                        let _ = slint::invoke_from_event_loop(move || {
                            if let Some(ui) = ui_weak.upgrade() {
                                ui.set_rewards_loading(false);
                                ui.set_reward_status_text(err.into());
                            }
                        });
                    }
                }
            });
        }
    };

    if initial_logged_in {
        trigger_refresh_rewards();
    }

    // Check engine binaries on startup
    {
        let cdir = config_dir.clone();
        let ui_weak = ui.as_weak();
        rt.spawn(async move {
            let status = check_engine_status(&cdir).await;
            let text = status.summary();
            let ready = status.is_ready();
            let _ = slint::invoke_from_event_loop(move || {
                if let Some(ui) = ui_weak.upgrade() {
                    ui.set_engine_status_text(text.into());
                    ui.set_engine_ready(ready);
                }
            });
        });
    }

    // Helper: refresh background player list
    let trigger_refresh_players = {
        let rt = Arc::clone(&rt);
        let arbiter = Arc::clone(&arbiter);
        let shared = Arc::clone(&shared);
        let ui_weak = ui.as_weak();
        move || {
            let arbiter = Arc::clone(&arbiter);
            let shared = Arc::clone(&shared);
            let ui_weak = ui_weak.clone();
            rt.spawn(async move {
                let sessions = arbiter.list_players().await;
                let (labels, selected_idx) = {
                    let mut st = shared.lock().unwrap();
                    let saved_id = st.config.media.selected_player_id.clone();
                    st.players = sessions.clone();
                    let mut labels = vec![SharedString::from("Авто (первый играющий плеер)")];
                    let mut idx = 0_i32;
                    for (i, s) in sessions.iter().enumerate() {
                        labels.push(SharedString::from(s.ui_label()));
                        if !saved_id.is_empty() && s.id == saved_id {
                            idx = (i + 1) as i32;
                        }
                    }
                    (labels, idx)
                };
                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_player_list(ModelRc::from(Rc::new(VecModel::from(labels))));
                        ui.set_selected_player_index(selected_idx);
                    }
                });
            });
        }
    };

    // Helper: test pause
    let trigger_test_pause = {
        let rt = Arc::clone(&rt);
        let arbiter = Arc::clone(&arbiter);
        let shared = Arc::clone(&shared);
        let ui_weak = ui.as_weak();
        move || {
            let arbiter = Arc::clone(&arbiter);
            let preferred = shared.lock().unwrap().config.media.selected_player_id.clone();
            let ui_weak = ui_weak.clone();

            let _ = slint::invoke_from_event_loop({
                let ui_weak = ui_weak.clone();
                move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_test_result_text("Проверяю паузу...".into());
                    }
                }
            });

            rt.spawn(async move {
                let paused_id = arbiter.pause_if_playing_raw(&preferred).await;

                let msg = if let Some(id) = paused_id {
                    let _ = slint::invoke_from_event_loop({
                        let ui_weak = ui_weak.clone();
                        move || {
                            if let Some(ui) = ui_weak.upgrade() {
                                ui.set_test_result_text("На паузе (2 сек)...".into());
                            }
                        }
                    });
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    let resumed = arbiter.resume_raw(&id).await;
                    if resumed {
                        "Пауза и возобновление работают"
                    } else {
                        "Пауза сработала, но возобновить не удалось"
                    }
                } else {
                    "Включите музыку в плеере перед тестом"
                };

                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_test_result_text(msg.into());
                    }
                });
            });
        }
    };

    // Helper: toggle OBS WebSocket connection
    let trigger_obs_toggle = {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let arbiter = Arc::clone(&arbiter);
        let overlay_state = Arc::clone(&overlay_state);
        let config_path = config_path.clone();
        let ui_weak = ui.as_weak();
        let tray_weak = tray.as_weak();

        move || {
            let Some(ui) = ui_weak.upgrade() else { return };

            {
                let mut st = shared.lock().unwrap();
                if let Some(stop_tx) = st.obs_stop_tx.take() {
                    let _ = stop_tx.send(());
                    return;
                }
            }

            let host = ui.get_obs_host().to_string();
            let port: u16 = ui.get_obs_port().parse().unwrap_or(4455);
            let password = ui.get_obs_password().to_string();
            let auto_reconnect = ui.get_obs_auto_connect();

            {
                let mut st = shared.lock().unwrap();
                st.config.obs.host = host.clone();
                st.config.obs.port = port;
                st.config.obs.password = password.clone();
                st.config.obs.auto_connect = auto_reconnect;
                let _ = st.config.save(&config_path);
            }

            ui.set_obs_status_text("Подключение...".into());

            let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
            let (stop_tx, stop_rx) = oneshot::channel();
            shared.lock().unwrap().obs_stop_tx = Some(stop_tx);

            rt.spawn(run_obs_session(
                host,
                port,
                password,
                auto_reconnect,
                ev_tx,
                stop_rx,
            ));

            let shared_ev = Arc::clone(&shared);
            let arbiter_ev = Arc::clone(&arbiter);
            let overlay_ev = Arc::clone(&overlay_state);
            let ui_weak_ev = ui_weak.clone();
            let tray_weak_ev = tray_weak.clone();

            rt.spawn(async move {
                while let Some(event) = ev_rx.recv().await {
                    match event {
                        ObsEvent::Connected { inputs } => {
                            overlay_ev.update(|snap| snap.obs_connected = true);
                            let (labels, selected_idx) = {
                                let mut st = shared_ev.lock().unwrap();
                                st.obs_sources = inputs.clone();
                                let saved = st.config.obs.watched_source.clone();
                                let mut idx = 0_i32;
                                let labels: Vec<SharedString> = inputs
                                    .iter()
                                    .enumerate()
                                    .map(|(i, s)| {
                                        if s == &saved {
                                            idx = i as i32;
                                        }
                                        SharedString::from(s.as_str())
                                    })
                                    .collect();
                                if saved.is_empty() && !inputs.is_empty() {
                                    st.config.obs.watched_source = inputs[0].clone();
                                }
                                (labels, idx)
                            };
                            let ui_w = ui_weak_ev.clone();
                            let tray_w = tray_weak_ev.clone();
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade() {
                                    ui.set_obs_connected(true);
                                    ui.set_obs_status_text("Подключено".into());
                                    ui.set_status_text("Слежу за звуком источника OBS".into());
                                    if !labels.is_empty() {
                                        ui.set_obs_source_list(ModelRc::from(Rc::new(
                                            VecModel::from(labels),
                                        )));
                                        ui.set_selected_obs_source_index(selected_idx);
                                    }
                                }
                                if let Some(tr) = tray_w.upgrade() {
                                    tr.set_tray_status("TMSbot — OBS подключён".into());
                                }
                            });
                        }
                        ObsEvent::Reconnecting { reason } => {
                            shared_ev.lock().unwrap().guard.mark_resumed_in_memory();
                            arbiter_ev.release(AudioLease::ObsWidget).await;
                            let still_paused = arbiter_ev.is_paused_by_us().await;
                            overlay_ev.update(|snap| {
                                snap.obs_connected = false;
                                snap.paused_by_bot = still_paused;
                            });
                            let ui_w = ui_weak_ev.clone();
                            let tray_w = tray_weak_ev.clone();
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade() {
                                    ui.set_obs_connected(false);
                                    ui.set_is_paused_by_bot(still_paused);
                                    ui.set_obs_status_text(reason.into());
                                    ui.set_current_level_db(-60.0);
                                    ui.set_meter_progress(0.0);
                                }
                                if let Some(tr) = tray_w.upgrade() {
                                    tr.set_tray_status("TMSbot — ожидание OBS".into());
                                }
                            });
                        }
                        ObsEvent::Disconnected { reason } => {
                            {
                                let mut st = shared_ev.lock().unwrap();
                                st.obs_stop_tx = None;
                                st.guard.mark_resumed_in_memory();
                            }
                            arbiter_ev.release(AudioLease::ObsWidget).await;
                            let still_paused = arbiter_ev.is_paused_by_us().await;
                            overlay_ev.update(|snap| {
                                snap.obs_connected = false;
                                snap.paused_by_bot = still_paused;
                            });
                            let ui_w = ui_weak_ev.clone();
                            let tray_w = tray_weak_ev.clone();
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade() {
                                    ui.set_obs_connected(false);
                                    ui.set_is_paused_by_bot(still_paused);
                                    ui.set_obs_status_text(reason.into());
                                    ui.set_status_text("OBS отключён".into());
                                    ui.set_current_level_db(-60.0);
                                    ui.set_meter_progress(0.0);
                                }
                                if let Some(tr) = tray_w.upgrade() {
                                    tr.set_tray_status("TMSbot — OBS отключён".into());
                                }
                            });
                        }
                        ObsEvent::VolumeLevel {
                            source_name,
                            peak_db,
                        } => {
                            let (action, update_ui) = {
                                let mut st = shared_ev.lock().unwrap();
                                if st.config.obs.watched_source != source_name {
                                    continue;
                                }
                                let now = Instant::now();
                                let action = st.guard.on_audio_level(peak_db, now);
                                let should_paint = now.duration_since(st.last_meter_ui_update)
                                    >= Duration::from_millis(50);
                                if should_paint {
                                    st.last_meter_ui_update = now;
                                }
                                (action, should_paint)
                            };

                            if update_ui {
                                let progress = ((peak_db + 60.0) / 60.0).clamp(0.0, 1.0);
                                let ui_w = ui_weak_ev.clone();
                                let _ = slint::invoke_from_event_loop(move || {
                                    if let Some(ui) = ui_w.upgrade() {
                                        ui.set_current_level_db(peak_db);
                                        ui.set_meter_progress(progress);
                                    }
                                });
                            }

                            match action {
                                PauseAction::PauseBackground => {
                                    if arbiter_ev.acquire(AudioLease::ObsWidget).await {
                                        shared_ev.lock().unwrap().guard.mark_paused_in_memory();
                                        overlay_ev.update(|snap| snap.paused_by_bot = true);
                                        let ui_w = ui_weak_ev.clone();
                                        let tray_w = tray_weak_ev.clone();
                                        let _ = slint::invoke_from_event_loop(move || {
                                            if let Some(ui) = ui_w.upgrade() {
                                                ui.set_is_paused_by_bot(true);
                                                ui.set_status_text(
                                                    "Фоновая музыка на паузе (играет заказ)".into(),
                                                );
                                            }
                                            if let Some(tr) = tray_w.upgrade() {
                                                tr.set_tray_status(
                                                    "TMSbot — фон на паузе".into(),
                                                );
                                            }
                                        });
                                    }
                                }
                                PauseAction::ResumeBackground => {
                                    let resumed = arbiter_ev.release(AudioLease::ObsWidget).await;
                                    shared_ev.lock().unwrap().guard.mark_resumed_in_memory();
                                    let still_paused = arbiter_ev.is_paused_by_us().await;
                                    overlay_ev.update(|snap| snap.paused_by_bot = still_paused);
                                    let status = if still_paused {
                                        "Фоновая музыка на паузе (играет заказ Twitch)"
                                    } else if resumed {
                                        "Фоновая музыка возобновлена"
                                    } else {
                                        "Слежу за звуком источника OBS"
                                    };
                                    let ui_w = ui_weak_ev.clone();
                                    let tray_w = tray_weak_ev.clone();
                                    let _ = slint::invoke_from_event_loop(move || {
                                        if let Some(ui) = ui_w.upgrade() {
                                            ui.set_is_paused_by_bot(still_paused);
                                            ui.set_status_text(status.into());
                                        }
                                        if let Some(tr) = tray_w.upgrade() {
                                            tr.set_tray_status(if still_paused {
                                                "TMSbot — фон на паузе".into()
                                            } else {
                                                "TMSbot — OBS подключён".into()
                                            });
                                        }
                                    });
                                }
                                PauseAction::None => {}
                            }
                        }
                    }
                }
            });
        }
    };

    trigger_refresh_players();

    // Tray callbacks
    {
        let ui_weak = ui.as_weak();
        tray.on_open_window(move || {
            if let Some(ui) = ui_weak.upgrade() {
                let _ = ui.show();
            }
        });
    }
    {
        let tx = web_cmd_tx.clone();
        tray.on_toggle_pause(move || {
            let _ = tx.send(ControlCommand::TogglePause);
        });
    }
    {
        let tx = web_cmd_tx.clone();
        tray.on_skip_track(move || {
            let _ = tx.send(ControlCommand::Skip);
        });
    }
    tray.on_test_pause(trigger_test_pause.clone());
    {
        let rt = Arc::clone(&rt);
        let tray_weak = tray.as_weak();
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        tray.on_quit_app(move || {
            graceful_shutdown(&rt, &shared, &config_path);
            if let Some(tr) = tray_weak.upgrade() {
                tr.set_tray_visible(false);
            }
            let _ = slint::quit_event_loop();
        });
    }

    // Window close -> tray (or graceful quit)
    {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let tray_weak = tray.as_weak();
        let config_path = config_path.clone();
        ui.window().on_close_requested(move || {
            let hide_to_tray = shared.lock().unwrap().config.minimize_to_tray;
            if hide_to_tray {
                info!("Сворачиваю окно в системный трей.");
                CloseRequestResponse::HideWindow
            } else {
                graceful_shutdown(&rt, &shared, &config_path);
                if let Some(tr) = tray_weak.upgrade() {
                    tr.set_tray_visible(false);
                }
                let _ = slint::quit_event_loop();
                CloseRequestResponse::HideWindow
            }
        });
    }

    ui.on_refresh_players(trigger_refresh_players);
    ui.on_test_pause(trigger_test_pause);
    ui.on_toggle_obs_connection(trigger_obs_toggle.clone());

    // Live player & queue controls
    {
        let tx = web_cmd_tx.clone();
        ui.on_toggle_pause(move || {
            let _ = tx.send(ControlCommand::TogglePause);
        });
    }
    {
        let tx = web_cmd_tx.clone();
        ui.on_skip_track(move || {
            let _ = tx.send(ControlCommand::Skip);
        });
    }
    {
        let tx = web_cmd_tx.clone();
        ui.on_ban_current(move || {
            let _ = tx.send(ControlCommand::BanCurrent);
        });
    }
    {
        let tx = web_cmd_tx.clone();
        ui.on_remove_queue_item(move |idx| {
            if idx >= 0 {
                let _ = tx.send(ControlCommand::RemoveAt(idx as usize));
            }
        });
    }
    {
        let tx = web_cmd_tx.clone();
        ui.on_move_queue_item_up(move |idx| {
            if idx > 0 {
                let i = idx as usize;
                let _ = tx.send(ControlCommand::MoveQueueItem { from: i, to: i - 1 });
            }
        });
    }
    {
        let tx = web_cmd_tx.clone();
        ui.on_move_queue_item_down(move |idx| {
            if idx >= 0 {
                let i = idx as usize;
                let _ = tx.send(ControlCommand::MoveQueueItem { from: i, to: i + 1 });
            }
        });
    }
    {
        let tx = web_cmd_tx.clone();
        ui.on_promote_queue_item(move |idx| {
            if idx > 0 {
                let _ = tx.send(ControlCommand::PromoteQueueItem(idx as usize));
            }
        });
    }
    {
        let tx = web_cmd_tx.clone();
        ui.on_toggle_queue_closed(move || {
            let _ = tx.send(ControlCommand::ToggleQueueClosed);
        });
    }
    {
        let shared = Arc::clone(&shared);
        let tx = web_cmd_tx.clone();
        ui.on_replay_history_item(move |idx| {
            if idx < 0 {
                return;
            }
            let entry = shared.lock().unwrap().history.get(idx as usize).cloned();
            if let Some(h) = entry {
                let _ = tx.send(ControlCommand::ReplayTrack {
                    url: h.url,
                    with_clip: h.with_clip,
                });
            }
        });
    }
    {
        let shared = Arc::clone(&shared);
        let ban_path = ban_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_ban_history_item(move |idx| {
            if idx < 0 {
                return;
            }
            let (running, url_opt) = {
                let st = shared.lock().unwrap();
                (
                    st.bot_cmd_tx.is_some(),
                    st.history.get(idx as usize).map(|h| h.url.clone()),
                )
            };
            let Some(url) = url_opt else { return };
            if running {
                let _ = tx.send(ControlCommand::BanUrl(url));
                return;
            }
            let model_items: Vec<SharedString> = {
                let mut st = shared.lock().unwrap();
                if !st.banned_urls.iter().any(|u| u == &url) {
                    st.banned_urls.push(url);
                    st.banned_urls.sort();
                }
                save_ban_list(&ban_path, &st.banned_urls);
                st.banned_urls
                    .iter()
                    .map(|u| SharedString::from(u.as_str()))
                    .collect()
            };
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_banned_items(ModelRc::from(Rc::new(VecModel::from(model_items))));
            }
        });
    }
    {
        let shared = Arc::clone(&shared);
        let history_path = history_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_clear_history(move || {
            let running = shared.lock().unwrap().bot_cmd_tx.is_some();
            if running {
                let _ = tx.send(ControlCommand::ClearHistory);
                return;
            }
            shared.lock().unwrap().history.clear();
            crate::player::queue::save_history(&history_path, &[]);
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_history_items(ModelRc::from(Rc::new(VecModel::from(
                    Vec::<HistoryRow>::new(),
                ))));
            }
        });
    }
    {
        let tx = web_cmd_tx.clone();
        let overlay_vol = Arc::clone(&overlay_state);
        let clip_vol = Arc::clone(&clip_hub);
        let ui_weak = ui.as_weak();
        ui.on_volume_changed(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let vol = ui.get_player_volume().clamp(5.0, 100.0) as u8;
            overlay_vol.update(|snap| snap.player_volume = vol);
            clip_vol.lock().unwrap().desired_volume = vol;
            let _ = tx.send(ControlCommand::SetVolume(vol));
        });
    }
    // Channel Rewards list management (audio + clip dual rewards)
    ui.on_refresh_rewards(trigger_refresh_rewards.clone());

    let make_create_reward_handler = |for_clip: bool| {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let twitch_auth = Arc::clone(&twitch_auth);
        let twitch_api = Arc::clone(&twitch_api);
        let config_path = config_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        let refresh_cb = trigger_refresh_rewards.clone();
        move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let (raw_title, raw_cost, default_title, default_cost) = if for_clip {
                (
                    ui.get_clip_reward_title().trim().to_string(),
                    ui.get_clip_reward_cost().trim().to_string(),
                    "Заказ музыки с клипом",
                    1000u32,
                )
            } else {
                (
                    ui.get_reward_title().trim().to_string(),
                    ui.get_reward_cost().trim().to_string(),
                    "Заказ музыки",
                    500u32,
                )
            };
            let title = if raw_title.is_empty() {
                default_title.to_string()
            } else {
                raw_title
            };
            let cost = raw_cost.parse::<u32>().unwrap_or(default_cost).max(1);

            {
                let mut st = shared.lock().unwrap();
                if for_clip {
                    st.config.twitch.clip_reward_title = title.clone();
                    st.config.twitch.clip_reward_cost = cost;
                } else {
                    st.config.twitch.reward_title = title.clone();
                    st.config.twitch.reward_cost = cost;
                }
                let _ = st.config.save(&config_path);
            }

            let kind = if for_clip { "клип-награду" } else { "аудио-награду" };
            ui.set_rewards_loading(true);
            ui.set_reward_status_text(format!("Создаю {kind} «{title}» ({cost} баллов)...").into());

            let shared = Arc::clone(&shared);
            let auth = Arc::clone(&twitch_auth);
            let api = Arc::clone(&twitch_api);
            let config_path = config_path.clone();
            let tx = tx.clone();
            let ui_weak = ui_weak.clone();
            let refresh_cb = refresh_cb.clone();
            rt.spawn(async move {
                let broadcaster_id = auth.lock().await.stored().map(|s| s.user_id.clone());
                let Some(bid) = broadcaster_id else {
                    let _ = slint::invoke_from_event_loop(move || {
                        if let Some(ui) = ui_weak.upgrade() {
                            ui.set_rewards_loading(false);
                            ui.set_reward_status_text("Сначала войдите в Twitch.".into());
                        }
                    });
                    return;
                };

                match api
                    .create_reward(&auth, &bid, &title, cost, DEFAULT_REWARD_PROMPT)
                    .await
                {
                    Ok(created) => {
                        {
                            let mut st = shared.lock().unwrap();
                            if for_clip {
                                st.config.twitch.clip_reward_id = created.id.clone();
                                st.config.twitch.clip_reward_title = created.title.clone();
                                st.config.twitch.clip_reward_cost = created.cost;
                            } else {
                                st.config.twitch.managed_reward_id = created.id.clone();
                                st.config.twitch.reward_title = created.title.clone();
                                st.config.twitch.reward_cost = created.cost;
                            }
                            let _ = st.config.save(&config_path);
                        }
                        let _ = tx.send(ControlCommand::SelectReward {
                            reward_id: created.id.clone(),
                            title: created.title.clone(),
                            cost: created.cost,
                            manageable: true,
                            for_clip,
                        });
                        let label = if for_clip { "клип-награда" } else { "аудио-награда" };
                        let msg = format!(
                            "Создана и выбрана управляемая {label} «{}» ({} баллов) — авто-возврат и авто-пауза доступны.",
                            created.title, created.cost
                        );
                        let _ = slint::invoke_from_event_loop(move || {
                            if let Some(ui) = ui_weak.upgrade() {
                                ui.set_reward_status_text(msg.into());
                            }
                            refresh_cb();
                        });
                    }
                    Err(err) => {
                        let _ = slint::invoke_from_event_loop(move || {
                            if let Some(ui) = ui_weak.upgrade() {
                                ui.set_rewards_loading(false);
                                ui.set_reward_status_text(err.into());
                            }
                        });
                    }
                }
            });
        }
    };
    ui.on_create_reward(make_create_reward_handler(false));
    ui.on_create_clip_reward(make_create_reward_handler(true));

    let make_select_reward_handler = |for_clip: bool| {
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        move |idx: i32| {
            if idx < 0 {
                return;
            }
            let (chosen, rows) = {
                let mut st = shared.lock().unwrap();
                let Some(rew) = st.channel_rewards.get(idx as usize).cloned() else {
                    return;
                };
                if for_clip {
                    st.config.twitch.clip_reward_id = rew.id.clone();
                    st.config.twitch.clip_reward_title = rew.title.clone();
                    st.config.twitch.clip_reward_cost = rew.cost;
                    if st.config.twitch.managed_reward_id == rew.id {
                        st.config.twitch.managed_reward_id.clear();
                    }
                } else {
                    st.config.twitch.managed_reward_id = rew.id.clone();
                    st.config.twitch.reward_title = rew.title.clone();
                    st.config.twitch.reward_cost = rew.cost;
                    if st.config.twitch.clip_reward_id == rew.id {
                        st.config.twitch.clip_reward_id.clear();
                    }
                }
                let _ = st.config.save(&config_path);
                let rows = build_reward_rows(
                    &st.channel_rewards,
                    &st.config.twitch.managed_reward_id,
                    &st.config.twitch.clip_reward_id,
                );
                (rew, rows)
            };

            if let Some(ui) = ui_weak.upgrade() {
                if for_clip {
                    ui.set_clip_reward_title(chosen.title.clone().into());
                    ui.set_clip_reward_cost(chosen.cost.to_string().into());
                } else {
                    ui.set_reward_title(chosen.title.clone().into());
                    ui.set_reward_cost(chosen.cost.to_string().into());
                }
                ui.set_channel_rewards(ModelRc::from(Rc::new(VecModel::from(rows))));
                let role = if for_clip { "для клипов (OBS /clip)" } else { "для аудио (mpv)" };
                let note = if chosen.is_manageable {
                    format!(
                        "Выбрана {role}: «{}» ({} баллов) — авто-возврат и авто-пауза включены",
                        chosen.title, chosen.cost
                    )
                } else {
                    let input_hint = if chosen.is_user_input_required {
                        ""
                    } else {
                        " — у награды выключен ввод текста, зрители не смогут указать ссылку"
                    };
                    format!(
                        "Выбрана {role}: «{}» ({} баллов) — режим чтения, авто-возврат недоступен{input_hint}",
                        chosen.title, chosen.cost
                    )
                };
                ui.set_reward_status_text(note.into());
            }

            let _ = tx.send(ControlCommand::SelectReward {
                reward_id: chosen.id,
                title: chosen.title,
                cost: chosen.cost,
                manageable: chosen.is_manageable,
                for_clip,
            });
        }
    };
    ui.on_select_reward(make_select_reward_handler(false));
    ui.on_select_clip_reward(make_select_reward_handler(true));

    {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let twitch_auth = Arc::clone(&twitch_auth);
        let twitch_api = Arc::clone(&twitch_api);
        let ui_weak = ui.as_weak();
        let refresh_cb = trigger_refresh_rewards.clone();
        ui.on_toggle_reward_enabled(move |idx| {
            if idx < 0 {
                return;
            }
            let Some(rew) = shared.lock().unwrap().channel_rewards.get(idx as usize).cloned() else {
                return;
            };
            if !rew.is_manageable {
                return;
            }
            let new_enabled = !rew.is_enabled;
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_rewards_loading(true);
            }

            let auth = Arc::clone(&twitch_auth);
            let api = Arc::clone(&twitch_api);
            let ui_weak = ui_weak.clone();
            let refresh_cb = refresh_cb.clone();
            rt.spawn(async move {
                let Some(bid) = auth.lock().await.stored().map(|s| s.user_id.clone()) else {
                    return;
                };
                let res = api
                    .update_reward(
                        &auth,
                        &bid,
                        &rew.id,
                        None,
                        None,
                        None,
                        Some(new_enabled),
                        None,
                    )
                    .await;
                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        match res {
                            Ok(()) => {
                                let state_str = if new_enabled { "включена" } else { "выключена" };
                                ui.set_reward_status_text(
                                    format!("Награда «{}» {state_str}.", rew.title).into(),
                                );
                            }
                            Err(err) => {
                                ui.set_rewards_loading(false);
                                ui.set_reward_status_text(err.into());
                                return;
                            }
                        }
                    }
                    refresh_cb();
                });
            });
        });
    }

    {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let twitch_auth = Arc::clone(&twitch_auth);
        let twitch_api = Arc::clone(&twitch_api);
        let config_path = config_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        let refresh_cb = trigger_refresh_rewards.clone();
        ui.on_delete_reward(move |idx| {
            if idx < 0 {
                return;
            }
            let Some(rew) = shared.lock().unwrap().channel_rewards.get(idx as usize).cloned() else {
                return;
            };
            if !rew.is_manageable {
                return;
            }
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_rewards_loading(true);
            }

            let shared = Arc::clone(&shared);
            let auth = Arc::clone(&twitch_auth);
            let api = Arc::clone(&twitch_api);
            let config_path = config_path.clone();
            let tx = tx.clone();
            let ui_weak = ui_weak.clone();
            let refresh_cb = refresh_cb.clone();
            rt.spawn(async move {
                let Some(bid) = auth.lock().await.stored().map(|s| s.user_id.clone()) else {
                    return;
                };
                let res = api.delete_reward(&auth, &bid, &rew.id).await;
                if res.is_ok() {
                    let (was_audio, was_clip) = {
                        let mut st = shared.lock().unwrap();
                        let mut wa = false;
                        let mut wc = false;
                        if st.config.twitch.managed_reward_id == rew.id {
                            st.config.twitch.managed_reward_id.clear();
                            wa = true;
                        }
                        if st.config.twitch.clip_reward_id == rew.id {
                            st.config.twitch.clip_reward_id.clear();
                            wc = true;
                        }
                        if wa || wc {
                            let _ = st.config.save(&config_path);
                        }
                        (wa, wc)
                    };
                    if was_audio {
                        let _ = tx.send(ControlCommand::SelectReward {
                            reward_id: String::new(),
                            title: String::new(),
                            cost: 0,
                            manageable: false,
                            for_clip: false,
                        });
                    }
                    if was_clip {
                        let _ = tx.send(ControlCommand::SelectReward {
                            reward_id: String::new(),
                            title: String::new(),
                            cost: 0,
                            manageable: false,
                            for_clip: true,
                        });
                    }
                }
                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        match res {
                            Ok(()) => {
                                ui.set_reward_status_text(
                                    format!("Награда «{}» удалена из Twitch.", rew.title).into(),
                                );
                            }
                            Err(err) => {
                                ui.set_rewards_loading(false);
                                ui.set_reward_status_text(err.into());
                                return;
                            }
                        }
                    }
                    refresh_cb();
                });
            });
        });
    }

    // Whitelist management for free-request chat command (live-synced to running bot)
    {
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_add_whitelist_user(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let raw = ui.get_whitelist_input().to_string();
            let candidates: Vec<String> = raw
                .split(|c: char| c == ',' || c == ';' || c.is_whitespace())
                .map(normalize_login)
                .filter(|s| !s.is_empty())
                .collect();
            if candidates.is_empty() {
                return;
            }
            ui.set_whitelist_input("".into());

            let (items, cmd_update) = {
                let mut st = shared.lock().unwrap();
                for login in candidates {
                    if !st.config.twitch.sr_whitelist.iter().any(|u| u == &login) {
                        st.config.twitch.sr_whitelist.push(login);
                    }
                }
                let _ = st.config.save(&config_path);
                let items: Vec<SharedString> = st
                    .config
                    .twitch
                    .sr_whitelist
                    .iter()
                    .map(|u| SharedString::from(u.as_str()))
                    .collect();
                let upd = ControlCommand::UpdateChatRules {
                    enable_chat_commands: st.config.twitch.enable_chat_commands,
                    sr_command: st.config.twitch.sr_command.clone(),
                    sr_clip_command: st.config.twitch.sr_clip_command.clone(),
                    sr_whitelist_only: st.config.twitch.sr_whitelist_only,
                    sr_whitelist: st.config.twitch.sr_whitelist.clone(),
                };
                (items, upd)
            };

            ui.set_sr_whitelist_items(ModelRc::from(Rc::new(VecModel::from(items))));
            let _ = tx.send(cmd_update);
        });
    }

    {
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_remove_whitelist_user(move |idx| {
            if idx < 0 {
                return;
            }
            let (items, cmd_update) = {
                let mut st = shared.lock().unwrap();
                let i = idx as usize;
                if i < st.config.twitch.sr_whitelist.len() {
                    st.config.twitch.sr_whitelist.remove(i);
                    let _ = st.config.save(&config_path);
                }
                let items: Vec<SharedString> = st
                    .config
                    .twitch
                    .sr_whitelist
                    .iter()
                    .map(|u| SharedString::from(u.as_str()))
                    .collect();
                let upd = ControlCommand::UpdateChatRules {
                    enable_chat_commands: st.config.twitch.enable_chat_commands,
                    sr_command: st.config.twitch.sr_command.clone(),
                    sr_clip_command: st.config.twitch.sr_clip_command.clone(),
                    sr_whitelist_only: st.config.twitch.sr_whitelist_only,
                    sr_whitelist: st.config.twitch.sr_whitelist.clone(),
                };
                (items, upd)
            };

            if let Some(ui) = ui_weak.upgrade() {
                ui.set_sr_whitelist_items(ModelRc::from(Rc::new(VecModel::from(items))));
            }
            let _ = tx.send(cmd_update);
        });
    }

    let make_sync_reward_handler = |for_clip: bool| {
        let tx = web_cmd_tx.clone();
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        let ui_weak = ui.as_weak();
        move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let (raw_title, raw_cost, default_title, default_cost) = if for_clip {
                (
                    ui.get_clip_reward_title().trim().to_string(),
                    ui.get_clip_reward_cost().trim().to_string(),
                    "Заказ музыки с клипом",
                    1000u32,
                )
            } else {
                (
                    ui.get_reward_title().trim().to_string(),
                    ui.get_reward_cost().trim().to_string(),
                    "Заказ музыки",
                    500u32,
                )
            };
            let title = if raw_title.is_empty() {
                default_title.to_string()
            } else {
                raw_title
            };
            let cost = raw_cost.parse::<u32>().unwrap_or(default_cost).max(1);
            {
                let mut st = shared.lock().unwrap();
                if for_clip {
                    st.config.twitch.clip_reward_title = title.clone();
                    st.config.twitch.clip_reward_cost = cost;
                } else {
                    st.config.twitch.reward_title = title.clone();
                    st.config.twitch.reward_cost = cost;
                }
                let _ = st.config.save(&config_path);
            }
            let _ = tx.send(ControlCommand::SyncReward {
                title,
                cost,
                for_clip,
            });
        }
    };
    ui.on_sync_reward(make_sync_reward_handler(false));
    ui.on_sync_clip_reward(make_sync_reward_handler(true));

    {
        let shared = Arc::clone(&shared);
        let arbiter = Arc::clone(&arbiter);
        let rt = Arc::clone(&rt);
        let config_path = config_path.clone();
        ui.on_player_selected(move |idx| {
            let chosen_id = {
                let mut st = shared.lock().unwrap();
                let id = if idx <= 0 {
                    String::new()
                } else {
                    st.players
                        .get((idx - 1) as usize)
                        .map(|p| p.id.clone())
                        .unwrap_or_default()
                };
                st.config.media.selected_player_id = id.clone();
                let _ = st.config.save(&config_path);
                id
            };
            let arbiter = Arc::clone(&arbiter);
            rt.spawn(async move {
                arbiter.set_preferred_player(chosen_id).await;
            });
        });
    }

    {
        let shared = Arc::clone(&shared);
        let arbiter = Arc::clone(&arbiter);
        let rt = Arc::clone(&rt);
        let twitch_auth = Arc::clone(&twitch_auth);
        let save_gen = Arc::clone(&settings_save_gen);
        let config_path = config_path.clone();
        let clip_hub_settings = Arc::clone(&clip_hub);
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_settings_changed(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let smooth = ui.get_smooth_fade_enabled();
            let minimize = ui.get_minimize_to_tray();
            let auto_connect = ui.get_obs_auto_connect();
            let trigger_db = ui.get_trigger_db();
            let release_db = (trigger_db - 5.0).max(-60.0);
            let delay_sec = ui.get_release_delay_sec();
            let yt_mode = YoutubeTransportMode::from_index(ui.get_youtube_transport_index());
            let proxy_url = ui.get_custom_proxy_url().to_string();
            let cookie_idx = ui.get_cookies_browser_index().max(0) as usize;
            let cookies_browser = COOKIE_BROWSERS
                .get(cookie_idx)
                .copied()
                .unwrap_or("")
                .to_string();
            let cookies_file = ui.get_cookies_file_path().trim().to_string();

            let client_id = ui.get_twitch_client_id().trim().to_string();
            let reward_title = ui.get_reward_title().trim().to_string();
            let reward_cost = ui
                .get_reward_cost()
                .trim()
                .parse::<u32>()
                .ok()
                .filter(|&c| c > 0);
            let clip_reward_title = ui.get_clip_reward_title().trim().to_string();
            let clip_reward_cost = ui
                .get_clip_reward_cost()
                .trim()
                .parse::<u32>()
                .ok()
                .filter(|&c| c > 0);
            let max_track_seconds = ui
                .get_max_track_min()
                .trim()
                .parse::<u64>()
                .ok()
                .map(|m| m.min(60) * 60);
            let min_track_seconds = ui
                .get_min_track_sec()
                .trim()
                .parse::<u64>()
                .ok()
                .map(|s| s.min(3600));
            let user_cooldown_seconds = ui
                .get_user_cooldown_sec()
                .trim()
                .parse::<u64>()
                .ok()
                .map(|s| s.min(3600));
            let global_cooldown_seconds = ui
                .get_global_cooldown_sec()
                .trim()
                .parse::<u64>()
                .ok()
                .map(|s| s.min(600));
            let dedup_window_minutes = ui
                .get_dedup_window_min()
                .trim()
                .parse::<u64>()
                .ok()
                .map(|m| m.min(1440));
            let max_queue_size = ui
                .get_max_queue_size()
                .trim()
                .parse::<usize>()
                .ok()
                .map(|n| n.min(500));
            let max_per_user = ui
                .get_max_per_user()
                .trim()
                .parse::<usize>()
                .ok()
                .map(|n| n.min(100));
            let count_active_track_in_user_limit = ui.get_count_active_track_in_user_limit();
            let max_per_user_window = ui
                .get_max_per_user_window()
                .trim()
                .parse::<usize>()
                .ok()
                .map(|n| n.min(500));
            let user_limit_window_minutes = ui
                .get_user_limit_window_min()
                .trim()
                .parse::<u64>()
                .ok()
                .filter(|&m| m > 0)
                .map(|m| m.min(1440));
            let whitelist_bypasses_limits = ui.get_whitelist_bypasses_limits();
            let mods_bypass_limits = ui.get_mods_bypass_limits();
            let min_youtube_views = ui
                .get_min_youtube_views()
                .trim()
                .parse::<u64>()
                .ok()
                .map(|v| v.min(1_000_000_000));
            let block_age_restricted = ui.get_block_age_restricted();
            let block_youtube_shorts = ui.get_block_youtube_shorts();
            let allow_youtube = ui.get_allow_youtube();
            let allow_vk_video = ui.get_allow_vk_video();
            let allow_rutube = ui.get_allow_rutube();
            let allow_soundcloud = ui.get_allow_soundcloud();
            let enable_cp = ui.get_enable_channel_points();
            let auto_pause_reward = ui.get_auto_pause_reward();
            let enable_chat = ui.get_enable_chat_commands();
            let sr_command = normalize_command(&ui.get_sr_command());
            let sr_clip_command = normalize_clip_command(&ui.get_sr_clip_command());
            let sr_whitelist_only = ui.get_sr_whitelist_only();
            let allow_search = ui.get_allow_text_search();
            let auto_refund = ui.get_auto_refund_on_error();
            let non_verbose = ui.get_non_verbose_mode();
            let clip_enabled = ui.get_clip_enabled();
            let volume = ui.get_player_volume().clamp(5.0, 100.0) as u8;
            let normalize_volume = ui.get_normalize_volume();

            let (
                clip_changed,
                volume_changed,
                smooth_changed,
                client_id_changed,
                client_secret_snap,
                kopuz_path,
            ) = {
                let mut st = shared.lock().unwrap();
                let prev_clip = st.config.twitch.clip_enabled;
                let prev_vol = st.config.twitch.player_volume;
                let prev_smooth = st.config.media.smooth_fade;
                let prev_cid = st.config.twitch.client_id.clone();

                st.config.minimize_to_tray = minimize;
                st.config.obs.auto_connect = auto_connect;
                st.config.media.smooth_fade = smooth;
                st.config.obs.trigger_db = trigger_db;
                st.config.obs.release_db = release_db;
                st.config.obs.release_delay_sec = delay_sec;
                st.config.network.youtube_transport = yt_mode;
                st.config.network.proxy_url = proxy_url;
                st.config.network.cookies_browser = cookies_browser;
                st.config.network.cookies_file = cookies_file;
                st.config.twitch.client_id = client_id.clone();
                if !reward_title.is_empty() {
                    st.config.twitch.reward_title = reward_title;
                }
                if let Some(cost) = reward_cost {
                    st.config.twitch.reward_cost = cost;
                }
                if !clip_reward_title.is_empty() {
                    st.config.twitch.clip_reward_title = clip_reward_title;
                }
                if let Some(cost) = clip_reward_cost {
                    st.config.twitch.clip_reward_cost = cost;
                }
                if let Some(secs) = max_track_seconds {
                    st.config.twitch.max_track_seconds = secs;
                }
                if let Some(secs) = min_track_seconds {
                    st.config.twitch.min_track_seconds = secs;
                }
                if let Some(cd) = user_cooldown_seconds {
                    st.config.twitch.user_cooldown_seconds = cd;
                }
                if let Some(gcd) = global_cooldown_seconds {
                    st.config.twitch.global_cooldown_seconds = gcd;
                }
                if let Some(dw) = dedup_window_minutes {
                    st.config.twitch.dedup_window_minutes = dw;
                }
                if let Some(mq) = max_queue_size {
                    st.config.twitch.max_queue_size = mq;
                }
                if let Some(mpu) = max_per_user {
                    st.config.twitch.max_per_user = mpu;
                }
                st.config.twitch.count_active_track_in_user_limit =
                    count_active_track_in_user_limit;
                if let Some(mpuw) = max_per_user_window {
                    st.config.twitch.max_per_user_window = mpuw;
                }
                if let Some(wm) = user_limit_window_minutes {
                    st.config.twitch.user_limit_window_minutes = wm;
                }
                st.config.twitch.whitelist_bypasses_limits = whitelist_bypasses_limits;
                st.config.twitch.mods_bypass_limits = mods_bypass_limits;
                if let Some(mv) = min_youtube_views {
                    st.config.twitch.min_youtube_views = mv;
                }
                st.config.twitch.block_age_restricted = block_age_restricted;
                st.config.twitch.block_youtube_shorts = block_youtube_shorts;
                st.config.twitch.allow_youtube = allow_youtube;
                st.config.twitch.allow_vk_video = allow_vk_video;
                st.config.twitch.allow_rutube = allow_rutube;
                st.config.twitch.allow_soundcloud = allow_soundcloud;
                st.config.twitch.enable_channel_points = enable_cp;
                st.config.twitch.auto_pause_reward = auto_pause_reward;
                st.config.twitch.enable_chat_commands = enable_chat;
                st.config.twitch.sr_command = sr_command;
                st.config.twitch.sr_clip_command = sr_clip_command;
                st.config.twitch.sr_whitelist_only = sr_whitelist_only;
                st.config.twitch.allow_text_search = allow_search;
                st.config.twitch.announce_in_chat = !non_verbose;
                st.config.twitch.auto_refund_on_error = auto_refund;
                st.config.twitch.clip_enabled = clip_enabled;
                st.config.twitch.player_volume = volume;
                st.config.twitch.normalize_volume = normalize_volume;
                st.guard
                    .update_thresholds(trigger_db, release_db, Duration::from_secs_f32(delay_sec));

                (
                    clip_enabled != prev_clip,
                    volume != prev_vol,
                    smooth != prev_smooth,
                    client_id != prev_cid,
                    st.config.twitch.client_secret.clone(),
                    (
                        st.config.media.kopuzctl_path.clone(),
                        st.config.media.fade_duration_ms,
                    ),
                )
            };

            if clip_changed || volume_changed {
                let mut hub = clip_hub_settings.lock().unwrap();
                hub.clip_enabled = clip_enabled;
                hub.desired_volume = volume;
                if clip_changed && !clip_enabled {
                    hub.clear_any();
                }
            }
            if volume_changed {
                let _ = tx.send(ControlCommand::SetVolume(volume));
            }
            if clip_changed {
                let _ = tx.send(ControlCommand::SetClipEnabled(clip_enabled));
            }
            if client_id_changed {
                let auth = Arc::clone(&twitch_auth);
                rt.spawn(async move {
                    auth.lock()
                        .await
                        .set_client_credentials(client_id, client_secret_snap);
                });
            }
            if smooth_changed {
                let arbiter = Arc::clone(&arbiter);
                rt.spawn(async move {
                    arbiter
                        .update_settings(kopuz_path.0, smooth, kopuz_path.1)
                        .await;
                });
            }

            // Debounce disk writes and live UpdateBotConfig / UpdateNetworkConfig propagation (300ms)
            let rev = save_gen.fetch_add(1, Ordering::SeqCst) + 1;
            let save_gen_task = Arc::clone(&save_gen);
            let shared_task = Arc::clone(&shared);
            let config_path_task = config_path.clone();
            let tx_task = tx.clone();
            rt.spawn(async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                if save_gen_task.load(Ordering::SeqCst) != rev {
                    return;
                }
                let cfg_snap = shared_task.lock().unwrap().config.clone();
                let _ = cfg_snap.save(&config_path_task);
                let _ = tx_task.send(ControlCommand::UpdateBotConfig(Box::new(cfg_snap.twitch)));
                let _ = tx_task.send(ControlCommand::UpdateNetworkConfig(Box::new(cfg_snap.network)));
            });
        });
    }

    {
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        ui.on_obs_source_selected(move |idx| {
            let mut st = shared.lock().unwrap();
            if let Some(src) = st.obs_sources.get(idx as usize).cloned() {
                info!("Выбран источник OBS для отслеживания: {src}");
                st.config.obs.watched_source = src;
                let _ = st.config.save(&config_path);
            }
        });
    }

    // 1-Click Twitch OAuth 2.0 Authorization Code + PKCE (S256)
    {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let twitch_auth = Arc::clone(&twitch_auth);
        let oauth_slot = Arc::clone(&oauth_slot);
        let config_path = config_path.clone();
        let ui_weak = ui.as_weak();
        let trigger_refresh_rewards = trigger_refresh_rewards.clone();
        ui.on_twitch_login(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let custom_client_id = ui.get_twitch_client_id().trim().to_string();
            let (client_secret, http_port) = {
                let mut st = shared.lock().unwrap();
                st.config.twitch.client_id = custom_client_id.clone();
                let _ = st.config.save(&config_path);
                (st.config.twitch.client_secret.clone(), st.config.http_port)
            };

            let active_client_id = effective_client_id(&custom_client_id);
            let session = match PkceAuthSession::generate(active_client_id.clone(), http_port) {
                Ok(s) => s,
                Err(err) => {
                    ui.set_bot_status_text(err.into());
                    return;
                }
            };

            let (cb_tx, cb_rx) = oneshot::channel();
            {
                let mut slot = oauth_slot.lock().unwrap();
                *slot = Some(cb_tx);
            }

            let auth_url = session.authorize_url();
            let _ = webbrowser::open(&auth_url);

            ui.set_twitch_auth_busy(true);
            ui.set_bot_status_text(
                "Открыт браузер — подтвердите вход на Twitch (возврат автоматический)...".into(),
            );

            let auth = Arc::clone(&twitch_auth);
            let oauth_slot = Arc::clone(&oauth_slot);
            let ui_weak = ui_weak.clone();
            let refresh_cb = trigger_refresh_rewards.clone();

            rt.spawn(async move {
                let cb_result = tokio::time::timeout(Duration::from_secs(180), cb_rx).await;

                let exchange_res = match cb_result {
                    Ok(Ok(cb)) => {
                        if let Some(err) = cb.error {
                            Err(format!("Авторизация отклонена Twitch: {err}"))
                        } else if cb.state.as_deref() != Some(session.state.as_str()) {
                            Err("Несовпадение OAuth state (защита от CSRF). Повторите вход."
                                .to_string())
                        } else if let Some(code) = cb.code {
                            let mut a = auth.lock().await;
                            a.set_client_credentials(active_client_id, client_secret);
                            a.exchange_pkce_code(&session, &code).await
                        } else {
                            Err("Twitch не вернул код авторизации.".to_string())
                        }
                    }
                    Ok(Err(_)) => Err("Сессия входа была заменена новой попыткой.".to_string()),
                    Err(_) => {
                        oauth_slot.lock().unwrap().take();
                        Err("Время ожидания входа в браузере (3 мин) истекло.".to_string())
                    }
                };

                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_twitch_auth_busy(false);
                        match exchange_res {
                            Ok(stored) => {
                                ui.set_twitch_logged_in(true);
                                ui.set_twitch_account_text(format!("@{}", stored.login).into());
                                ui.set_bot_status_text(
                                    "Вход выполнен — нажмите «Запустить плеер»".into(),
                                );
                                refresh_cb();
                            }
                            Err(err) => {
                                ui.set_bot_status_text(err.into());
                            }
                        }
                    }
                });
            });
        });
    }

    // Twitch logout: wait cleanly for bot shutdown (so reward auto-pauses and no token write races),
    // then revoke token on Twitch (`POST /oauth2/revoke`) and remove local `tokens.json`.
    {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let twitch_auth = Arc::clone(&twitch_auth);
        let ui_weak = ui.as_weak();
        ui.on_twitch_logout(move || {
            let bot_handle = {
                let mut st = shared.lock().unwrap();
                if let Some(tx) = st.bot_stop_tx.take() {
                    let _ = tx.send(());
                }
                st.bot_cmd_tx = None;
                st.channel_rewards.clear();
                st.bot_task.take()
            };

            if let Some(ui) = ui_weak.upgrade() {
                ui.set_bot_status_text("Отзываю токен Twitch и выхожу...".into());
                ui.set_channel_rewards(ModelRc::from(Rc::new(VecModel::from(Vec::<RewardRow>::new()))));
            }

            let auth = Arc::clone(&twitch_auth);
            let ui_weak = ui_weak.clone();
            rt.spawn(async move {
                if let Some(handle) = bot_handle {
                    let _ = tokio::time::timeout(Duration::from_secs(4), handle).await;
                }
                auth.lock().await.revoke_and_clear().await;

                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_twitch_logged_in(false);
                        ui.set_twitch_account_text("Не авторизован".into());
                        ui.set_bot_status_text("Токен отозван — вы вышли из аккаунта Twitch".into());
                    }
                });
            });
        });
    }

    // Toggle built-in standalone Twitch Song Request player
    let trigger_toggle_bot = {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let twitch_auth = Arc::clone(&twitch_auth);
        let twitch_api = Arc::clone(&twitch_api);
        let arbiter = Arc::clone(&arbiter);
        let overlay_state = Arc::clone(&overlay_state);
        let clip_hub = Arc::clone(&clip_hub);
        let config_dir = config_dir.clone();
        let config_path = config_path.clone();
        let ui_weak = ui.as_weak();
        let tray_weak = tray.as_weak();
        let trigger_refresh_rewards = trigger_refresh_rewards.clone();

        move || {
            {
                let mut st = shared.lock().unwrap();
                if let Some(stop_tx) = st.bot_stop_tx.take() {
                    let _ = stop_tx.send(());
                    st.bot_cmd_tx = None;
                    return;
                }
            }

            let cfg_snapshot = shared.lock().unwrap().config.clone();
            let (stop_tx, stop_rx) = oneshot::channel();
            let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
            let (ui_tx, mut ui_rx) = mpsc::unbounded_channel();

            let handle = rt.spawn(run_twitch_bot(
                cfg_snapshot,
                config_dir.clone(),
                Arc::clone(&twitch_auth),
                Arc::clone(&twitch_api),
                Arc::clone(&arbiter),
                Arc::clone(&overlay_state),
                Arc::clone(&clip_hub),
                cmd_rx,
                ui_tx,
                stop_rx,
            ));

            {
                let mut st = shared.lock().unwrap();
                st.bot_stop_tx = Some(stop_tx);
                st.bot_task = Some(handle);
                st.bot_cmd_tx = Some(cmd_tx);
            }

            let ui_weak_ev = ui_weak.clone();
            let tray_weak_ev = tray_weak.clone();
            let shared_ev = Arc::clone(&shared);
            let config_path_ev = config_path.clone();
            let save_gen_ev = Arc::clone(&settings_save_gen);
            let rt_ev = Arc::clone(&rt);
            let refresh_ev = trigger_refresh_rewards.clone();

            rt.spawn(async move {
                while let Some(upd) = ui_rx.recv().await {
                    let ui_w = ui_weak_ev.clone();
                    let tray_w = tray_weak_ev.clone();
                    let refresh_c = refresh_ev.clone();
                    match upd {
                        BotUiUpdate::Status(text) => {
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade() {
                                    ui.set_bot_status_text(text.into());
                                }
                            });
                        }
                        BotUiUpdate::RewardInfo {
                            for_clip,
                            reward_id,
                            status_note,
                        } => {
                            let mut need_refresh = false;
                            if let Some(id) = reward_id {
                                let mut st = shared_ev.lock().unwrap();
                                let slot = if for_clip {
                                    &mut st.config.twitch.clip_reward_id
                                } else {
                                    &mut st.config.twitch.managed_reward_id
                                };
                                if *slot != id {
                                    *slot = id;
                                    let _ = st.config.save(&config_path_ev);
                                    need_refresh = true;
                                }
                            }
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade() {
                                    ui.set_reward_status_text(status_note.into());
                                }
                                if need_refresh {
                                    refresh_c();
                                }
                            });
                        }
                        BotUiUpdate::Running(running) => {
                            if !running {
                                let mut st = shared_ev.lock().unwrap();
                                st.bot_stop_tx = None;
                                st.bot_task = None;
                                st.bot_cmd_tx = None;
                            }
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade() {
                                    ui.set_bot_running(running);
                                    if !running {
                                        ui.set_player_paused(false);
                                        ui.set_track_progress(0.0);
                                        ui.set_elapsed_text("--:-- / --:--".into());
                                    }
                                }
                                if let Some(tr) = tray_w.upgrade() {
                                    tr.set_tray_status(if running {
                                        "TMSbot — плеер активен".into()
                                    } else {
                                        "TMSbot — остановлен".into()
                                    });
                                }
                            });
                        }
                        BotUiUpdate::QueueChanged {
                            now_playing,
                            queue_lines,
                        } => {
                            let is_idle = now_playing == "Ничего не играет";
                            let model_items: Vec<SharedString> =
                                queue_lines.into_iter().map(SharedString::from).collect();
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade() {
                                    ui.set_now_playing_text(now_playing.into());
                                    ui.set_queue_items(ModelRc::from(Rc::new(VecModel::from(
                                        model_items,
                                    ))));
                                    if is_idle {
                                        ui.set_player_paused(false);
                                        ui.set_track_progress(0.0);
                                        ui.set_elapsed_text("--:-- / --:--".into());
                                    }
                                }
                            });
                        }
                        BotUiUpdate::Progress {
                            elapsed_sec,
                            duration_sec,
                            paused,
                        } => {
                            let elapsed_str = match duration_sec {
                                Some(dur) if dur > 0 => {
                                    format!("{} / {}", format_mmss(elapsed_sec), format_mmss(dur))
                                }
                                _ => format!("{} / --:--", format_mmss(elapsed_sec)),
                            };
                            let progress = duration_sec
                                .filter(|&d| d > 0)
                                .map(|d| (elapsed_sec as f32 / d as f32).clamp(0.0, 1.0))
                                .unwrap_or(0.0);
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade() {
                                    ui.set_elapsed_text(elapsed_str.into());
                                    ui.set_track_progress(progress);
                                    ui.set_player_paused(paused);
                                }
                            });
                        }
                        BotUiUpdate::BanListChanged(bans) => {
                            shared_ev.lock().unwrap().banned_urls = bans.clone();
                            let model_items: Vec<SharedString> =
                                bans.into_iter().map(SharedString::from).collect();
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade() {
                                    ui.set_banned_items(ModelRc::from(Rc::new(VecModel::from(
                                        model_items,
                                    ))));
                                }
                            });
                        }
                        BotUiUpdate::HistoryChanged(entries) => {
                            shared_ev.lock().unwrap().history = entries.clone();
                            let rows = build_history_rows(&entries);
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade() {
                                    ui.set_history_items(ModelRc::from(Rc::new(VecModel::from(
                                        rows,
                                    ))));
                                }
                            });
                        }
                        BotUiUpdate::QueueClosed(closed) => {
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade() {
                                    ui.set_queue_closed(closed);
                                }
                            });
                        }
                        BotUiUpdate::VolumeChanged(vol) => {
                            shared_ev.lock().unwrap().config.twitch.player_volume = vol;
                            let rev = save_gen_ev.fetch_add(1, Ordering::SeqCst) + 1;
                            let sg = Arc::clone(&save_gen_ev);
                            let sh = Arc::clone(&shared_ev);
                            let cp = config_path_ev.clone();
                            rt_ev.spawn(async move {
                                tokio::time::sleep(Duration::from_millis(300)).await;
                                if sg.load(Ordering::SeqCst) != rev {
                                    return;
                                }
                                let cfg_snap = sh.lock().unwrap().config.clone();
                                let _ = cfg_snap.save(&cp);
                            });
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade()
                                    && (ui.get_player_volume() - vol as f32).abs() >= 1.0
                                {
                                    ui.set_player_volume(vol as f32);
                                }
                            });
                        }
                        BotUiUpdate::BackgroundPaused(paused) => {
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade() {
                                    ui.set_is_paused_by_bot(paused);
                                    if paused {
                                        ui.set_status_text(
                                            "Фоновая музыка на паузе (играет заказ Twitch)".into(),
                                        );
                                    } else {
                                        ui.set_status_text("Фоновая музыка возобновлена".into());
                                    }
                                }
                            });
                        }
                    }
                }
            });
        }
    };
    ui.on_toggle_bot(trigger_toggle_bot.clone());

    // Detect local proxies
    {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        let ui_weak = ui.as_weak();
        ui.on_detect_local_proxy(move || {
            let shared = Arc::clone(&shared);
            let config_path = config_path.clone();
            let ui_weak = ui_weak.clone();
            rt.spawn(async move {
                let found = network::detect_local_proxies().await;
                let (status_msg, first_url) = if let Some(first) = found.first() {
                    let list: Vec<String> = found
                        .iter()
                        .map(|p| format!("{} ({})", p.label, p.url))
                        .collect();
                    {
                        let mut st = shared.lock().unwrap();
                        st.config.network.proxy_url = first.url.clone();
                        let _ = st.config.save(&config_path);
                    }
                    (
                        format!("Найдены локальные прокси: {}", list.join(", ")),
                        Some(first.url.clone()),
                    )
                } else {
                    (
                        "Локальные прокси-порты не обнаружены. Попробуйте «Проверить YT» (проверит встроенный Userspace TLS-Split).".to_string(),
                        None,
                    )
                };

                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_proxy_detect_text(status_msg.into());
                        if let Some(url) = first_url {
                            ui.set_custom_proxy_url(url.into());
                        }
                    }
                });
            });
        });
    }

    // One-click YouTube diagnostic probe
    {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        let ui_weak = ui.as_weak();
        ui.on_probe_youtube(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            ui.set_youtube_diag_busy(true);
            ui.set_proxy_detect_text(
                "Проверяю цепочку: Прямое -> Userspace TLS-Split -> Локальный прокси...".into(),
            );

            let (proxy_url, force_ipv4) = {
                let st = shared.lock().unwrap();
                (
                    st.config.network.proxy_url.clone(),
                    st.config.network.force_ipv4,
                )
            };

            let shared = Arc::clone(&shared);
            let config_path = config_path.clone();
            let ui_weak = ui_weak.clone();

            rt.spawn(async move {
                let report = network::probe::run_youtube_diagnostic(&proxy_url, force_ipv4).await;
                {
                    let mut st = shared.lock().unwrap();
                    st.config.network.youtube_transport = report.recommended_mode;
                    if let Some(ref url) = report.recommended_proxy_url {
                        st.config.network.proxy_url = url.clone();
                    }
                    let _ = st.config.save(&config_path);
                }

                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_youtube_diag_busy(false);
                        ui.set_youtube_transport_index(report.recommended_mode.to_index());
                        if let Some(url) = report.recommended_proxy_url {
                            ui.set_custom_proxy_url(url.into());
                        }
                        ui.set_proxy_detect_text(report.summary.into());
                    }
                });
            });
        });
    }

    // Copy local OBS Dock / Overlay URLs to clipboard
    {
        let rt = Arc::clone(&rt);
        let ui_weak = ui.as_weak();
        ui.on_copy_dock_url(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let url = ui.get_dock_url_text().to_string();
            let ok = arboard::Clipboard::new()
                .and_then(|mut cb| cb.set_text(url))
                .is_ok();
            ui.set_dock_copy_label(if ok { "Скопировано" } else { "Ошибка" }.into());
            let ui_w = ui_weak.clone();
            rt.spawn(async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_w.upgrade() {
                        ui.set_dock_copy_label("Копировать".into());
                    }
                });
            });
        });
    }
    {
        let rt = Arc::clone(&rt);
        let ui_weak = ui.as_weak();
        ui.on_copy_overlay_url(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let url = ui.get_overlay_url_text().to_string();
            let ok = arboard::Clipboard::new()
                .and_then(|mut cb| cb.set_text(url))
                .is_ok();
            ui.set_overlay_copy_label(if ok { "Скопировано" } else { "Ошибка" }.into());
            let ui_w = ui_weak.clone();
            rt.spawn(async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_w.upgrade() {
                        ui.set_overlay_copy_label("Копировать".into());
                    }
                });
            });
        });
    }
    {
        let rt = Arc::clone(&rt);
        let ui_weak = ui.as_weak();
        ui.on_copy_clip_url(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let url = ui.get_clip_url_text().to_string();
            let ok = arboard::Clipboard::new()
                .and_then(|mut cb| cb.set_text(url))
                .is_ok();
            ui.set_clip_copy_label(if ok { "Скопировано" } else { "Ошибка" }.into());
            let ui_w = ui_weak.clone();
            rt.spawn(async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_w.upgrade() {
                        ui.set_clip_copy_label("Копировать".into());
                    }
                });
            });
        });
    }

    // 1-click download/update yt-dlp + deno (+ mpv via winget on Windows)
    {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let config_dir = config_dir.clone();
        let ui_weak = ui.as_weak();
        ui.on_update_engine(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            ui.set_engine_update_busy(true);
            ui.set_engine_update_msg("Скачиваю свежие yt-dlp и deno...".into());

            let proxy = shared.lock().unwrap().config.network.proxy_url.clone();
            let cdir = config_dir.clone();
            let ui_weak = ui_weak.clone();

            rt.spawn(async move {
                let trimmed = proxy.trim();
                let proxy_opt = if !trimmed.is_empty() && network::is_proxy_reachable(trimmed).await
                {
                    Some(trimmed)
                } else {
                    if !trimmed.is_empty() {
                        warn!(
                            "Сохранённый прокси ({trimmed}) недоступен — скачиваю yt-dlp/deno напрямую"
                        );
                    }
                    None
                };
                let res = download_or_update_engine(&cdir, proxy_opt).await;
                let status = check_engine_status(&cdir).await;
                let status_line = status.summary();
                let ready = status.is_ready();

                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_engine_update_busy(false);
                        ui.set_engine_status_text(status_line.into());
                        ui.set_engine_ready(ready);
                        match res {
                            Ok(msg) => ui.set_engine_update_msg(msg.into()),
                            Err(err) => ui.set_engine_update_msg(err.into()),
                        }
                    }
                });
            });
        });
    }

    // Ban-list management (live-synced when bot runs, persisted directly when stopped)
    {
        let shared = Arc::clone(&shared);
        let ban_path = ban_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_add_ban_url(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let raw = ui.get_ban_url_input().trim().to_string();
            if raw.is_empty() {
                return;
            }
            ui.set_ban_url_input("".into());

            let running = shared.lock().unwrap().bot_cmd_tx.is_some();
            if running {
                let _ = tx.send(ControlCommand::BanUrl(raw));
                return;
            }

            let normalized = parse_request_input(&raw, false)
                .map(|p| p.target)
                .unwrap_or(raw);
            let model_items: Vec<SharedString> = {
                let mut st = shared.lock().unwrap();
                if !st.banned_urls.iter().any(|u| u == &normalized) {
                    st.banned_urls.push(normalized);
                    st.banned_urls.sort();
                }
                save_ban_list(&ban_path, &st.banned_urls);
                st.banned_urls
                    .iter()
                    .map(|u| SharedString::from(u.as_str()))
                    .collect()
            };
            ui.set_banned_items(ModelRc::from(Rc::new(VecModel::from(model_items))));
        });
    }
    {
        let shared = Arc::clone(&shared);
        let ban_path = ban_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_remove_ban_url(move |idx| {
            if idx < 0 {
                return;
            }
            let (running, url_opt) = {
                let st = shared.lock().unwrap();
                (
                    st.bot_cmd_tx.is_some(),
                    st.banned_urls.get(idx as usize).cloned(),
                )
            };
            let Some(url) = url_opt else { return };
            if running {
                let _ = tx.send(ControlCommand::UnbanUrl(url));
                return;
            }

            let model_items: Vec<SharedString> = {
                let mut st = shared.lock().unwrap();
                st.banned_urls.retain(|u| u != &url);
                save_ban_list(&ban_path, &st.banned_urls);
                st.banned_urls
                    .iter()
                    .map(|u| SharedString::from(u.as_str()))
                    .collect()
            };
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_banned_items(ModelRc::from(Rc::new(VecModel::from(model_items))));
            }
        });
    }
    {
        let shared = Arc::clone(&shared);
        let ban_path = ban_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_clear_ban_list(move || {
            let running = shared.lock().unwrap().bot_cmd_tx.is_some();
            if running {
                let _ = tx.send(ControlCommand::ClearBans);
                return;
            }
            {
                let mut st = shared.lock().unwrap();
                st.banned_urls.clear();
                save_ban_list(&ban_path, &st.banned_urls);
            }
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_banned_items(ModelRc::from(Rc::new(VecModel::from(
                    Vec::<SharedString>::new(),
                ))));
            }
        });
    }

    // Moderation: reset session limit counters & cooldowns
    {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_reset_user_limits(move || {
            let running = shared.lock().unwrap().bot_cmd_tx.is_some();
            if running {
                let _ = tx.send(ControlCommand::ResetUserLimits);
            }
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_moderation_feedback_text(if running {
                    "Лимиты сброшены".into()
                } else {
                    "Бот остановлен".into()
                });
            }
            let ui_clear = ui_weak.clone();
            rt.spawn(async move {
                tokio::time::sleep(Duration::from_secs(3)).await;
                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_clear.upgrade() {
                        ui.set_moderation_feedback_text("".into());
                    }
                });
            });
        });
    }

    // Moderation: stop-words list (title & uploader)
    {
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_add_stop_word(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let raw = ui.get_stop_word_input().to_string();
            let candidates: Vec<String> = raw
                .split([',', ';'])
                .map(|s| s.trim().to_lowercase())
                .filter(|s| !s.is_empty())
                .collect();
            if candidates.is_empty() {
                return;
            }
            ui.set_stop_word_input("".into());

            let (items, tc_snap) = {
                let mut st = shared.lock().unwrap();
                for word in candidates {
                    if !st.config.twitch.stop_words.iter().any(|w| w == &word) {
                        st.config.twitch.stop_words.push(word);
                    }
                }
                st.config.twitch.stop_words.sort();
                let _ = st.config.save(&config_path);
                let items: Vec<SharedString> = st
                    .config
                    .twitch
                    .stop_words
                    .iter()
                    .map(|w| SharedString::from(w.as_str()))
                    .collect();
                (items, st.config.twitch.clone())
            };
            ui.set_stop_word_items(ModelRc::from(Rc::new(VecModel::from(items))));
            let _ = tx.send(ControlCommand::UpdateBotConfig(Box::new(tc_snap)));
        });
    }
    {
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_remove_stop_word(move |idx| {
            if idx < 0 {
                return;
            }
            let (items, tc_snap) = {
                let mut st = shared.lock().unwrap();
                let i = idx as usize;
                if i < st.config.twitch.stop_words.len() {
                    st.config.twitch.stop_words.remove(i);
                    let _ = st.config.save(&config_path);
                }
                let items: Vec<SharedString> = st
                    .config
                    .twitch
                    .stop_words
                    .iter()
                    .map(|w| SharedString::from(w.as_str()))
                    .collect();
                (items, st.config.twitch.clone())
            };
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_stop_word_items(ModelRc::from(Rc::new(VecModel::from(items))));
            }
            let _ = tx.send(ControlCommand::UpdateBotConfig(Box::new(tc_snap)));
        });
    }
    {
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_clear_stop_words(move || {
            let tc_snap = {
                let mut st = shared.lock().unwrap();
                st.config.twitch.stop_words.clear();
                let _ = st.config.save(&config_path);
                st.config.twitch.clone()
            };
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_stop_word_items(ModelRc::from(Rc::new(VecModel::from(
                    Vec::<SharedString>::new(),
                ))));
            }
            let _ = tx.send(ControlCommand::UpdateBotConfig(Box::new(tc_snap)));
        });
    }

    // Moderation: viewer ban list (never bans built-in tester login)
    {
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_add_ban_user(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let raw = ui.get_ban_user_input().to_string();
            let candidates: Vec<String> = raw
                .split(|c: char| c == ',' || c == ';' || c.is_whitespace())
                .map(normalize_login)
                .filter(|s| !s.is_empty() && !is_builtin_tester(s))
                .collect();
            ui.set_ban_user_input("".into());
            if candidates.is_empty() {
                return;
            }

            let (items, tc_snap) = {
                let mut st = shared.lock().unwrap();
                for login in candidates {
                    if !st.config.twitch.banned_users.iter().any(|u| u == &login) {
                        st.config.twitch.banned_users.push(login);
                    }
                }
                st.config.twitch.banned_users.sort();
                let _ = st.config.save(&config_path);
                let items: Vec<SharedString> = st
                    .config
                    .twitch
                    .banned_users
                    .iter()
                    .map(|u| SharedString::from(u.as_str()))
                    .collect();
                (items, st.config.twitch.clone())
            };
            ui.set_banned_user_items(ModelRc::from(Rc::new(VecModel::from(items))));
            let _ = tx.send(ControlCommand::UpdateBotConfig(Box::new(tc_snap)));
        });
    }
    {
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_remove_ban_user(move |idx| {
            if idx < 0 {
                return;
            }
            let (items, tc_snap) = {
                let mut st = shared.lock().unwrap();
                let i = idx as usize;
                if i < st.config.twitch.banned_users.len() {
                    st.config.twitch.banned_users.remove(i);
                    let _ = st.config.save(&config_path);
                }
                let items: Vec<SharedString> = st
                    .config
                    .twitch
                    .banned_users
                    .iter()
                    .map(|u| SharedString::from(u.as_str()))
                    .collect();
                (items, st.config.twitch.clone())
            };
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_banned_user_items(ModelRc::from(Rc::new(VecModel::from(items))));
            }
            let _ = tx.send(ControlCommand::UpdateBotConfig(Box::new(tc_snap)));
        });
    }
    {
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        let tx = web_cmd_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_clear_ban_users(move || {
            let tc_snap = {
                let mut st = shared.lock().unwrap();
                st.config.twitch.banned_users.clear();
                let _ = st.config.save(&config_path);
                st.config.twitch.clone()
            };
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_banned_user_items(ModelRc::from(Rc::new(VecModel::from(
                    Vec::<SharedString>::new(),
                ))));
            }
            let _ = tx.send(ControlCommand::UpdateBotConfig(Box::new(tc_snap)));
        });
    }

    // Open GitHub Releases page when user clicks update pill
    {
        let shared = Arc::clone(&shared);
        ui.on_open_update_url(move || {
            let url = shared
                .lock()
                .unwrap()
                .update_release_url
                .clone()
                .unwrap_or_else(|| RELEASES_PAGE_URL.to_string());
            let _ = webbrowser::open(&url);
        });
    }

    // Non-blocking background update check 3 seconds after startup
    {
        let shared = Arc::clone(&shared);
        let ui_weak = ui.as_weak();
        rt.spawn(async move {
            tokio::time::sleep(Duration::from_secs(3)).await;
            let proxy = shared.lock().unwrap().config.network.proxy_url.clone();
            let trimmed = proxy.trim();
            let proxy_opt = if !trimmed.is_empty() && network::is_proxy_reachable(trimmed).await {
                Some(trimmed)
            } else {
                None
            };
            if let Some(info) = check_for_updates(env!("CARGO_PKG_VERSION"), proxy_opt).await {
                let ver = info.latest_version.clone();
                shared.lock().unwrap().update_release_url = Some(info.release_url);
                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_update_available_version(ver.into());
                    }
                });
            }
        });
    }

    if cfg.obs.auto_connect {
        trigger_obs_toggle();
    }

    if initial_logged_in {
        trigger_toggle_bot();
    }

    tray.show()?;
    ui.show()?;
    slint::run_event_loop()
}
