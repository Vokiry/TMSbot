//! Native Rust + Slint entry point for Twitch Music Stack.

#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod config;
mod media;
mod network;
mod state;
mod triggers;

use crate::config::{AppConfig, YoutubeTransportMode};
use crate::media::{MediaController, PlayerSession};
use crate::state::{PauseAction, PauseGuard};
use crate::triggers::obs_ws::{run_obs_session, ObsEvent};

use slint::{ComponentHandle, ModelRc, SharedString, VecModel};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tracing::{info, warn};

slint::include_modules!();

struct SharedRuntime {
    config: AppConfig,
    players: Vec<PlayerSession>,
    obs_sources: Vec<String>,
    obs_stop_tx: Option<oneshot::Sender<()>>,
    guard: PauseGuard,
    last_meter_ui_update: Instant,
}

fn main() -> Result<(), slint::PlatformError> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "twitch_musicbot=info".into()),
        )
        .init();

    let rt = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("Failed to start Tokio runtime"),
    );

    let config_dir = AppConfig::default_config_dir();
    let config_path = AppConfig::default_config_path();
    let state_file = config_dir.join("paused_by_us.json");
    let cfg = AppConfig::load_or_default(&config_path);

    let media = Arc::new(tokio::sync::Mutex::new(MediaController::new(
        cfg.media.kopuzctl_path.clone(),
        cfg.media.smooth_fade,
        cfg.media.fade_duration_ms,
    )));

    // Fail-open recovery: if previous run crashed while pausing background music, resume it now.
    if let Some(prev_player) = PauseGuard::check_fail_open_recovery(&state_file) {
        warn!("Обнаружен незакрытый флаг паузы для '{prev_player}' — возобновляю музыку.");
        let media_clone = Arc::clone(&media);
        rt.spawn(async move {
            let ctrl = media_clone.lock().await;
            ctrl.resume(&prev_player).await;
        });
    }

    let guard = PauseGuard::new(
        cfg.obs.trigger_db,
        cfg.obs.release_db,
        Duration::from_secs_f32(cfg.obs.release_delay_sec),
        state_file,
    );

    let shared = Arc::new(Mutex::new(SharedRuntime {
        config: cfg.clone(),
        players: Vec::new(),
        obs_sources: Vec::new(),
        obs_stop_tx: None,
        guard,
        last_meter_ui_update: Instant::now() - Duration::from_secs(1),
    }));

    let ui = AppWindow::new()?;

    // Hydrate UI from saved config
    ui.set_smooth_fade_enabled(cfg.media.smooth_fade);
    ui.set_obs_host(cfg.obs.host.clone().into());
    ui.set_obs_port(cfg.obs.port.to_string().into());
    ui.set_obs_password(cfg.obs.password.clone().into());
    ui.set_trigger_db(cfg.obs.trigger_db);
    ui.set_release_db(cfg.obs.release_db);
    ui.set_release_delay_sec(cfg.obs.release_delay_sec);
    ui.set_youtube_transport_index(cfg.network.youtube_transport.to_index());
    ui.set_custom_proxy_url(cfg.network.proxy_url.clone().into());

    // Helper: refresh player list asynchronously
    let trigger_refresh_players = {
        let rt = Arc::clone(&rt);
        let media = Arc::clone(&media);
        let shared = Arc::clone(&shared);
        let ui_weak = ui.as_weak();
        move || {
            let media = Arc::clone(&media);
            let shared = Arc::clone(&shared);
            let ui_weak = ui_weak.clone();
            rt.spawn(async move {
                let sessions = {
                    let ctrl = media.lock().await;
                    ctrl.list_players().await
                };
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

    // Initial player scan on startup
    trigger_refresh_players();

    // Callback: refresh players
    {
        let refresh = trigger_refresh_players.clone();
        ui.on_refresh_players(refresh);
    }

    // Callback: player selected
    {
        let shared = Arc::clone(&shared);
        let config_path = config_path.clone();
        ui.on_player_selected(move |idx| {
            let mut st = shared.lock().unwrap();
            let chosen_id = if idx <= 0 {
                String::new()
            } else {
                st.players
                    .get((idx - 1) as usize)
                    .map(|p| p.id.clone())
                    .unwrap_or_default()
            };
            st.config.media.selected_player_id = chosen_id;
            let _ = st.config.save(&config_path);
        });
    }

    // Callback: test pause (pause for 2 seconds -> resume)
    {
        let rt = Arc::clone(&rt);
        let media = Arc::clone(&media);
        let shared = Arc::clone(&shared);
        let ui_weak = ui.as_weak();
        ui.on_test_pause(move || {
            let media = Arc::clone(&media);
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
                let paused_id = {
                    let ctrl = media.lock().await;
                    ctrl.pause_if_playing(&preferred).await
                };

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
                    let resumed = {
                        let ctrl = media.lock().await;
                        ctrl.resume(&id).await
                    };
                    if resumed {
                        "Готово! Пауза и возобновление работают."
                    } else {
                        "Пауза сработала, но возобновить не удалось."
                    }
                } else {
                    "Включите музыку в плеере перед тестом."
                };

                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_test_result_text(msg.into());
                    }
                });
            });
        });
    }

    // Callback: settings changed (save config + update PauseGuard & MediaController)
    {
        let shared = Arc::clone(&shared);
        let media = Arc::clone(&media);
        let rt = Arc::clone(&rt);
        let config_path = config_path.clone();
        let ui_weak = ui.as_weak();
        ui.on_settings_changed(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let smooth = ui.get_smooth_fade_enabled();
            let trigger_db = ui.get_trigger_db();
            let release_db = (trigger_db - 5.0).max(-60.0);
            let delay_sec = ui.get_release_delay_sec();
            let yt_mode = YoutubeTransportMode::from_index(ui.get_youtube_transport_index());
            let proxy_url = ui.get_custom_proxy_url().to_string();

            let kopuz_path = {
                let mut st = shared.lock().unwrap();
                st.config.media.smooth_fade = smooth;
                st.config.obs.trigger_db = trigger_db;
                st.config.obs.release_db = release_db;
                st.config.obs.release_delay_sec = delay_sec;
                st.config.network.youtube_transport = yt_mode;
                st.config.network.proxy_url = proxy_url;
                st.guard
                    .update_thresholds(trigger_db, release_db, Duration::from_secs_f32(delay_sec));
                let _ = st.config.save(&config_path);
                (st.config.media.kopuzctl_path.clone(), st.config.media.fade_duration_ms)
            };

            let media = Arc::clone(&media);
            rt.spawn(async move {
                let mut ctrl = media.lock().await;
                ctrl.update_settings(kopuz_path.0, smooth, kopuz_path.1);
            });
        });
    }

    // Callback: OBS source selected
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

    // Callback: toggle OBS WebSocket connection
    {
        let rt = Arc::clone(&rt);
        let shared = Arc::clone(&shared);
        let media = Arc::clone(&media);
        let config_path = config_path.clone();
        let ui_weak = ui.as_weak();

        ui.on_toggle_obs_connection(move || {
            let Some(ui) = ui_weak.upgrade() else { return };

            // Disconnect if already connected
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

            {
                let mut st = shared.lock().unwrap();
                st.config.obs.host = host.clone();
                st.config.obs.port = port;
                st.config.obs.password = password.clone();
                let _ = st.config.save(&config_path);
            }

            ui.set_obs_status_text("Подключение...".into());

            let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
            let (stop_tx, stop_rx) = oneshot::channel();
            shared.lock().unwrap().obs_stop_tx = Some(stop_tx);

            rt.spawn(run_obs_session(host, port, password, ev_tx, stop_rx));

            let shared_ev = Arc::clone(&shared);
            let media_ev = Arc::clone(&media);
            let ui_weak_ev = ui_weak.clone();

            rt.spawn(async move {
                while let Some(event) = ev_rx.recv().await {
                    match event {
                        ObsEvent::Connected { inputs } => {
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
                            });
                        }
                        ObsEvent::Disconnected { reason } => {
                            shared_ev.lock().unwrap().obs_stop_tx = None;
                            let ui_w = ui_weak_ev.clone();
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_w.upgrade() {
                                    ui.set_obs_connected(false);
                                    ui.set_obs_status_text(reason.into());
                                    ui.set_status_text("OBS отключён".into());
                                    ui.set_current_level_db(-60.0);
                                    ui.set_meter_progress(0.0);
                                }
                            });
                        }
                        ObsEvent::VolumeLevel {
                            source_name,
                            peak_db,
                        } => {
                            let (action, preferred_player, update_ui) = {
                                let mut st = shared_ev.lock().unwrap();
                                if st.config.obs.watched_source != source_name {
                                    continue;
                                }
                                let now = Instant::now();
                                let action = st.guard.on_audio_level(peak_db, now);
                                let should_paint =
                                    now.duration_since(st.last_meter_ui_update) >= Duration::from_millis(50);
                                if should_paint {
                                    st.last_meter_ui_update = now;
                                }
                                (
                                    action,
                                    st.config.media.selected_player_id.clone(),
                                    should_paint,
                                )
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
                                    let paused_id = {
                                        let ctrl = media_ev.lock().await;
                                        ctrl.pause_if_playing(&preferred_player).await
                                    };
                                    if let Some(id) = paused_id {
                                        shared_ev.lock().unwrap().guard.mark_paused(id);
                                        let ui_w = ui_weak_ev.clone();
                                        let _ = slint::invoke_from_event_loop(move || {
                                            if let Some(ui) = ui_w.upgrade() {
                                                ui.set_is_paused_by_bot(true);
                                                ui.set_status_text(
                                                    "Фоновая музыка на паузе (играет заказ)".into(),
                                                );
                                            }
                                        });
                                    }
                                }
                                PauseAction::ResumeBackground => {
                                    let resumed = {
                                        let ctrl = media_ev.lock().await;
                                        ctrl.resume(&preferred_player).await
                                    };
                                    shared_ev.lock().unwrap().guard.mark_resumed();
                                    let status = if resumed {
                                        "Фоновая музыка возобновлена"
                                    } else {
                                        "Слежу за звуком источника OBS"
                                    };
                                    let ui_w = ui_weak_ev.clone();
                                    let _ = slint::invoke_from_event_loop(move || {
                                        if let Some(ui) = ui_w.upgrade() {
                                            ui.set_is_paused_by_bot(false);
                                            ui.set_status_text(status.into());
                                        }
                                    });
                                }
                                PauseAction::None => {}
                            }
                        }
                    }
                }
            });
        });
    }

    // Callback: detect local proxies (Hiddify / v2rayN / Nekoray / Clash / ByeDPI)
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
                        format!("Найдено: {}", list.join(", ")),
                        Some(first.url.clone()),
                    )
                } else {
                    (
                        "Локальные прокси-порты не обнаружены. Запустите Hiddify/v2rayN/Nekoray или используйте Userspace TLS-Split.".to_string(),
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

    ui.run()
}
