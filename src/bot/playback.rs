//! Background playback loop routing tracks to either OBS CEF `/clip` or headless `mpv`,
//! coordinated with `BackgroundAudioArbiter` and live SSE/UI progress updates.

use crate::bot::requests::{now_unix, sync_ui_and_overlay};
use crate::bot::BotUiUpdate;
use crate::config::{NetworkConfig, TwitchConfig};
use crate::media::arbiter::{AudioLease, BackgroundAudioArbiter};
use crate::player::mpv::{play_track, MpvControl, PlayOptions, PlayOutcome, PlaybackProgress};
use crate::player::queue::{append_history, save_history, HistoryEntry, RequestQueue};
use crate::player::resolver::{resolve_clip_stream, ResolveOptions, ResolvedClipStream};
use crate::triggers::twitch::api::TwitchApi;
use crate::triggers::twitch::auth::TwitchAuth;
use crate::web::{ClipEvent, ClipHub, SharedLiveState, TrackSummary};

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Notify};
use tracing::{info, warn};

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_playback_task(
    queue: Arc<Mutex<RequestQueue>>,
    queue_path: PathBuf,
    history: Arc<Mutex<Vec<HistoryEntry>>>,
    history_path: PathBuf,
    wake_player: Arc<Notify>,
    mpv_ctrl_slot: Arc<Mutex<Option<mpsc::UnboundedSender<MpvControl>>>>,
    live_volume: Arc<AtomicU8>,
    live_normalize: Arc<AtomicBool>,
    clip_enabled: Arc<AtomicBool>,
    clip_hub: Arc<Mutex<ClipHub>>,
    arbiter: Arc<BackgroundAudioArbiter>,
    api: Arc<TwitchApi>,
    auth: Arc<tokio::sync::Mutex<TwitchAuth>>,
    manageable_rewards: Arc<Mutex<HashSet<String>>>,
    active_redemption_id: Arc<Mutex<Option<String>>>,
    live: Arc<SharedLiveState>,
    ui_tx: mpsc::UnboundedSender<BotUiUpdate>,
    bdir: PathBuf,
    yt_dlp_path: String,
    mpv_path: String,
    effective_proxy: Option<String>,
    broadcaster_id: String,
    live_twitch: Arc<Mutex<TwitchConfig>>,
    live_network: Arc<Mutex<NetworkConfig>>,
    mut play_stop_rx: oneshot::Receiver<()>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut holding_lease = false;

        loop {
            let next_track = {
                let mut q = queue.lock().unwrap();
                let next = q.pop_next();
                q.set_active_requester(next.as_ref().map(|t| t.requester_id.clone()));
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
                            live.update(|snap| snap.paused_by_bot = still_paused);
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
                    live.update(|snap| snap.paused_by_bot = still_paused);
                    let _ = ui_tx.send(BotUiUpdate::BackgroundPaused(still_paused));
                    sync_ui_and_overlay(&queue, &live, &ui_tx, None);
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
                live.update(|snap| snap.paused_by_bot = true);
                let _ = ui_tx.send(BotUiUpdate::BackgroundPaused(true));
            }

            sync_ui_and_overlay(
                &queue,
                &live,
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

            // Forward live IPC progress to SharedLiveState (SSE + /api/state) & Slint UI
            let prog_live = Arc::clone(&live);
            let prog_ui = ui_tx.clone();
            let fallback_dur = track.duration_seconds;
            let prog_task = tokio::spawn(async move {
                while let Some(p) = prog_rx.recv().await {
                    let dur = p.duration_seconds.or(fallback_dur);
                    prog_live.update(|snap| {
                        snap.elapsed_seconds = p.elapsed_seconds;
                        snap.player_paused = p.paused;
                        if let Some(ref mut np) = snap.now_playing
                            && dur.is_some()
                        {
                            np.duration_seconds = dur;
                        }
                    });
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
                cookies_browser: (!cookies_browser.is_empty()).then_some(cookies_browser.as_str()),
                volume: live_volume.load(Ordering::Relaxed),
                normalize_volume: live_normalize.load(Ordering::Relaxed),
            };

            let can_manage = !track.reward_id.is_empty()
                && manageable_rewards.lock().unwrap().contains(&track.reward_id);

            let result = tokio::select! {
                _ = &mut play_stop_rx => {
                    let _ = mpv_tx.send(MpvControl::Skip);
                    clip_hub.lock().unwrap().clear_any();
                    let elapsed = live.read().elapsed_seconds;
                    if elapsed >= 5 {
                        record_history_entry(&history, &history_path, &ui_tx, &track);
                    }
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
                    live.update(|snap| snap.paused_by_bot = still_paused);
                    let _ = ui_tx.send(BotUiUpdate::BackgroundPaused(still_paused));
                    queue.lock().unwrap().set_active_requester(None);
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
            queue.lock().unwrap().set_active_requester(None);
            *active_redemption_id.lock().unwrap() = None;
            prog_task.abort();

            let _ = ui_tx.send(BotUiUpdate::Progress {
                elapsed_sec: 0,
                duration_sec: None,
                paused: false,
            });

            match result {
                Ok(PlayOutcome::Finished | PlayOutcome::Skipped) => {
                    record_history_entry(&history, &history_path, &ui_tx, &track);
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

            sync_ui_and_overlay(&queue, &live, &ui_tx, None);
        }
    })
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
                    Some(MpvControl::SetNormalize(_)) => {}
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

fn record_history_entry(
    history: &Mutex<Vec<HistoryEntry>>,
    history_path: &std::path::Path,
    ui_tx: &mpsc::UnboundedSender<BotUiUpdate>,
    track: &crate::player::queue::QueuedTrack,
) {
    let snapshot = {
        let mut h = history.lock().unwrap();
        append_history(
            &mut h,
            HistoryEntry {
                title: track.title.clone(),
                url: track.url.clone(),
                duration_seconds: track.duration_seconds,
                provider: track.provider.clone(),
                requester_name: track.requester_name.clone(),
                with_clip: track.with_clip,
                played_at: now_unix(),
            },
        );
        save_history(history_path, &h);
        h.clone()
    };
    let _ = ui_tx.send(BotUiUpdate::HistoryChanged(snapshot));
}
