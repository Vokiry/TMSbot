//! Background playback loop routing tracks to either OBS CEF `/clip` or headless `mpv`,
//! coordinated with `BackgroundAudioArbiter` and live SSE/UI progress updates.

use crate::bot::requests::{now_unix, sync_ui_and_overlay};
use crate::bot::BotUiUpdate;
use crate::config::{NetworkConfig, TwitchConfig};
use crate::media::arbiter::{AudioLease, BackgroundAudioArbiter};
use crate::player::mpv::{play_track, MpvControl, PlayOptions, PlayOutcome, PlaybackProgress};
use crate::player::queue::{append_history, save_history, HistoryEntry, RequestQueue};
use crate::player::resolver::{download_clip_file, resolve_clip_stream, ResolveOptions};
use crate::triggers::twitch::api::TwitchApi;
use crate::triggers::twitch::auth::TwitchAuth;
use crate::web::{ClipEvent, ClipHub, ClipStreamSource, SharedLiveState, TrackSummary};

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, Notify};
use tracing::{info, warn};

static CLIP_FILE_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempFileGuard(PathBuf);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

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
    ffmpeg_path: Option<String>,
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

            let (cookies_browser, cookies_file, force_ipv4) = {
                let net = live_network.lock().unwrap();
                (
                    net.cookies_browser.clone(),
                    net.cookies_file.clone(),
                    net.force_ipv4,
                )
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
                cookies_file: (!cookies_file.is_empty()).then_some(cookies_file.as_str()),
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
                    ffmpeg_path.as_deref(),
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

/// Hybrid clip playback router for OBS Browser Source `/clip`:
/// 1. Primary: download a temporary local MP4/WebM (720p H.264+AAC when `ffmpeg` is available;
///    supports YouTube adaptive streams and VK Video / Rutube HLS reliably, instant Skip on cancel).
/// 2. Secondary: hardened IPv4-consistent streaming proxy (`resolve_clip_stream`, video+audio only).
/// 3. Seamless fallback to headless `mpv` audio if OBS `/clip` is unavailable or fails before 5s.
async fn play_track_with_optional_clip(
    opts: &PlayOptions<'_>,
    ffmpeg_path: Option<&str>,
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
            cookies_file: opts.cookies_file,
            timeout_secs: 60,
        };

        let stem = format!(
            "clip-{}-{}",
            std::process::id(),
            CLIP_FILE_SEQ.fetch_add(1, Ordering::Relaxed)
        );
        let mut temp_guard: Option<TempFileGuard> = None;

        // Track volume/pause changes arriving while downloading/resolving
        let mut desired_volume = opts.volume;
        let mut skipped_early = false;

        let dl_fut = download_clip_file(
            opts.url,
            opts.requires_proxy,
            ffmpeg_path,
            &resolve_opts,
            &stem,
        );
        tokio::pin!(dl_fut);
        let dl_res = loop {
            tokio::select! {
                res = &mut dl_fut => break res,
                maybe_ctrl = ctrl_rx.recv() => {
                    match maybe_ctrl {
                        Some(MpvControl::Skip) | None => {
                            info!("Клип пропущен во время загрузки: '{}'", opts.title);
                            skipped_early = true;
                            break Err("skipped".to_string());
                        }
                        Some(MpvControl::SetVolume(v)) => {
                            desired_volume = v.clamp(5, 100);
                            clip_hub.lock().unwrap().desired_volume = desired_volume;
                        }
                        Some(MpvControl::TogglePause) | Some(MpvControl::SetNormalize(_)) => {}
                    }
                }
            }
        };
        if skipped_early {
            return Ok(PlayOutcome::Skipped);
        }

        let source_opt = match dl_res {
            Ok(downloaded) => {
                info!(
                    "Локальный клип загружен для '{}': {}",
                    opts.title,
                    downloaded.path.display()
                );
                let src = ClipStreamSource::LocalFile {
                    path: downloaded.path.clone(),
                    content_type: downloaded.content_type,
                };
                temp_guard = Some(TempFileGuard(downloaded.path));
                Some(src)
            }
            Err(dl_err) => {
                warn!("Гибридная загрузка клипа не удалась ({dl_err}) — пробую потоковый прокси");
                let stream_opts = ResolveOptions {
                    timeout_secs: 20,
                    ..resolve_opts.clone()
                };
                let st_fut = resolve_clip_stream(opts.url, opts.requires_proxy, &stream_opts);
                tokio::pin!(st_fut);
                let st_res = loop {
                    tokio::select! {
                        res = &mut st_fut => break res,
                        maybe_ctrl = ctrl_rx.recv() => {
                            match maybe_ctrl {
                                Some(MpvControl::Skip) | None => {
                                    skipped_early = true;
                                    break Err("skipped".to_string());
                                }
                                Some(MpvControl::SetVolume(v)) => {
                                    desired_volume = v.clamp(5, 100);
                                    clip_hub.lock().unwrap().desired_volume = desired_volume;
                                }
                                Some(MpvControl::TogglePause) | Some(MpvControl::SetNormalize(_)) => {}
                            }
                        }
                    }
                };
                if skipped_early {
                    return Ok(PlayOutcome::Skipped);
                }
                match st_res {
                    Ok(stream) => {
                        let proxy_for_stream = opts
                            .requires_proxy
                            .then_some(opts.proxy_url)
                            .flatten()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(ToString::to_string);
                        Some(ClipStreamSource::RemoteProxy {
                            stream_url: stream.stream_url,
                            headers: stream.headers,
                            content_type: stream.content_type,
                            proxy_url: proxy_for_stream,
                            force_ipv4: opts.force_ipv4,
                        })
                    }
                    Err(st_err) => {
                        warn!("Видеопоток для '{}' недоступен ({st_err}) — проигрываю через mpv", opts.title);
                        None
                    }
                }
            }
        };

        if let Some(source) = source_opt {
            let cef_res = play_via_cef_clip(
                opts,
                desired_volume,
                source,
                clip_enabled,
                clip_hub,
                &mut ctrl_rx,
                &progress_tx,
            )
            .await;
            // Explicitly drop temp file AFTER clip_hub.clear_clip(seq) completes inside play_via_cef_clip
            drop(temp_guard);

            match cef_res {
                Ok(outcome) => return Ok(outcome),
                Err((cef_err, max_elapsed)) => {
                    if max_elapsed >= 5 {
                        warn!(
                            "OBS /clip прервался после {max_elapsed}с для '{}' ({cef_err}) — завершаю трек без возврата",
                            opts.title
                        );
                        return Ok(PlayOutcome::Finished);
                    }
                    warn!(
                        "OBS /clip не смог запустить '{}' ({cef_err}) — переключаюсь на mpv",
                        opts.title
                    );
                }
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
/// Returns `Err((reason, max_elapsed_seconds))` so early failures (<5s) seamlessly fall back to `mpv`,
/// and includes a 20s stall watchdog so a frozen video never blocks the queue forever.
async fn play_via_cef_clip(
    opts: &PlayOptions<'_>,
    initial_volume: u8,
    source: ClipStreamSource,
    clip_enabled: &AtomicBool,
    clip_hub: &Mutex<ClipHub>,
    ctrl_rx: &mut mpsc::UnboundedReceiver<MpvControl>,
    progress_tx: &mpsc::UnboundedSender<PlaybackProgress>,
) -> Result<PlayOutcome, (String, u64)> {
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let seq = clip_hub.lock().unwrap().start_clip(source, initial_volume, ev_tx);

    info!("OBS /clip старт (#{seq}): '{}' ({})", opts.title, opts.url);

    let mut started_playing = false;
    let mut max_elapsed = 0u64;
    let mut client_paused = false;
    let mut last_progress_at = Instant::now();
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
                        last_progress_at = Instant::now();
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
                        if elapsed_seconds > 0 {
                            started_playing = true;
                        }
                        if elapsed_seconds > max_elapsed || paused != client_paused {
                            max_elapsed = max_elapsed.max(elapsed_seconds);
                            last_progress_at = Instant::now();
                        }
                        client_paused = paused;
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
                        break Err((message, max_elapsed));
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
                        if max_elapsed >= 10 {
                            break Ok(PlayOutcome::Skipped);
                        }
                        break Err(("OBS Browser Source /clip был закрыт".to_string(), max_elapsed));
                    }
                } else {
                    disconnected_ticks = 0;
                }
                if !started_playing {
                    start_wait_ticks += 1;
                    if start_wait_ticks >= 20 {
                        warn!("OBS /clip не начал воспроизведение за 20с (#{seq})");
                        break Err(("Таймаут старта видео в OBS /clip".to_string(), max_elapsed));
                    }
                } else if !client_paused && last_progress_at.elapsed() >= Duration::from_secs(20) {
                    warn!("OBS /clip завис на {max_elapsed}с (#{seq}) — завершаю трек");
                    break Err(("Видеопоток в OBS /clip завис".to_string(), max_elapsed));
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
