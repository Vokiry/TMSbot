//! Smooth Windows WASAPI per-application volume fading (fade-out before pause, fade-in on resume).

use std::time::Duration;
use windows::core::Interface;
use windows::Win32::Media::Audio::{
    eMultimedia, eRender, AudioSessionStateActive, IAudioSessionControl2, IAudioSessionManager2,
    IMMDeviceEnumerator, ISimpleAudioVolume, MMDeviceEnumerator,
};
use windows::Win32::System::Com::{
    CoCreateInstance, CoInitializeEx, CoUninitialize, CLSCTX_ALL, COINIT_MULTITHREADED,
};
use windows::Win32::System::Threading::{
    OpenProcess, QueryFullProcessImageNameW, PROCESS_NAME_FORMAT, PROCESS_QUERY_LIMITED_INFORMATION,
};

const FADE_STEPS: u32 = 12;

/// Smoothly fade target app volume down to 0.0 in a single COM session and return its original volume.
pub async fn fade_out(app_hint: &str, duration: Duration) -> Option<f32> {
    let hint = app_hint.to_string();
    let step_delay = duration / FADE_STEPS.max(1);
    tokio::task::spawn_blocking(move || {
        with_matching_volume(&hint, |v| unsafe {
            let orig = v.GetMasterVolume().ok()?;
            if orig <= 0.01 {
                return Some(orig);
            }
            for i in 1..=FADE_STEPS {
                let vol = (orig * (1.0 - i as f32 / FADE_STEPS as f32)).clamp(0.0, 1.0);
                let _ = v.SetMasterVolume(vol, std::ptr::null());
                std::thread::sleep(step_delay);
            }
            Some(orig)
        })
    })
    .await
    .ok()
    .flatten()
}

/// Drop volume to 0.0 right before pressing Play so resume can smoothly fade back in.
pub async fn prepare_fade_in(app_hint: &str) -> Option<f32> {
    let hint = app_hint.to_string();
    tokio::task::spawn_blocking(move || {
        with_matching_volume(&hint, |v| unsafe {
            let orig = v.GetMasterVolume().ok()?;
            let _ = v.SetMasterVolume(0.0, std::ptr::null());
            Some(orig)
        })
    })
    .await
    .ok()
    .flatten()
}

/// Smoothly fade target app volume up to `target_vol` in a single COM session.
pub async fn fade_in(app_hint: &str, target_vol: f32, duration: Duration) {
    let hint = app_hint.to_string();
    let target = target_vol.clamp(0.0, 1.0);
    let step_delay = duration / FADE_STEPS.max(1);
    let _ = tokio::task::spawn_blocking(move || {
        with_matching_volume(&hint, |v| unsafe {
            for i in 1..=FADE_STEPS {
                let vol = (target * (i as f32 / FADE_STEPS as f32)).clamp(0.0, 1.0);
                let _ = v.SetMasterVolume(vol, std::ptr::null());
                std::thread::sleep(step_delay);
            }
            Some(())
        })
    })
    .await;
}

pub async fn get_volume(app_hint: &str) -> Option<f32> {
    let hint = app_hint.to_string();
    tokio::task::spawn_blocking(move || with_matching_volume(&hint, |v| unsafe { v.GetMasterVolume().ok() }))
        .await
        .ok()
        .flatten()
}

pub async fn set_volume(app_hint: &str, level: f32) {
    let hint = app_hint.to_string();
    let clamped = level.clamp(0.0, 1.0);
    let _ = tokio::task::spawn_blocking(move || {
        with_matching_volume(&hint, |v| unsafe {
            v.SetMasterVolume(clamped, std::ptr::null()).ok()
        })
    })
    .await;
}

fn with_matching_volume<T, F>(app_hint: &str, mut f: F) -> Option<T>
where
    F: FnMut(&ISimpleAudioVolume) -> Option<T>,
{
    let needle = extract_exe_stem(app_hint);
    if needle.is_empty() {
        return None;
    }

    unsafe {
        let hr = CoInitializeEx(None, COINIT_MULTITHREADED);
        let need_uninit = hr.is_ok();
        let result = find_and_apply(&needle, &mut f);
        if need_uninit {
            CoUninitialize();
        }
        result
    }
}

unsafe fn find_and_apply<T, F>(needle: &str, f: &mut F) -> Option<T>
where
    F: FnMut(&ISimpleAudioVolume) -> Option<T>,
{
    unsafe {
        let enumerator: IMMDeviceEnumerator =
            CoCreateInstance(&MMDeviceEnumerator, None, CLSCTX_ALL).ok()?;
        let device = enumerator
            .GetDefaultAudioEndpoint(eRender, eMultimedia)
            .ok()?;
        let manager: IAudioSessionManager2 = device.Activate(CLSCTX_ALL, None).ok()?;
        let session_enum = manager.GetSessionEnumerator().ok()?;
        let count = session_enum.GetCount().ok()?;

        let mut fallback_vol: Option<ISimpleAudioVolume> = None;

        for i in 0..count {
            let Ok(ctrl) = session_enum.GetSession(i) else {
                continue;
            };
            let Ok(ctrl2): Result<IAudioSessionControl2, _> = ctrl.cast() else {
                continue;
            };
            let Ok(pid) = ctrl2.GetProcessId() else {
                continue;
            };
            if pid == 0 {
                continue;
            }
            if let Some(proc_name) = process_name_for_pid(pid)
                && proc_name.to_ascii_lowercase().contains(needle)
                && let Ok(simple_vol) = ctrl.cast::<ISimpleAudioVolume>()
            {
                // Prefer the actively rendering session (avoids muted helper processes in Chromium/Electron).
                if ctrl.GetState().ok() == Some(AudioSessionStateActive) {
                    return f(&simple_vol);
                }
                if fallback_vol.is_none() {
                    fallback_vol = Some(simple_vol);
                }
            }
        }
        fallback_vol.as_ref().and_then(f)
    }
}

unsafe fn process_name_for_pid(pid: u32) -> Option<String> {
    unsafe {
        let handle = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, false, pid).ok()?;
        let mut buf = [0u16; 512];
        let mut len = buf.len() as u32;
        let ok = QueryFullProcessImageNameW(
            handle,
            PROCESS_NAME_FORMAT(0),
            windows::core::PWSTR(buf.as_mut_ptr()),
            &mut len,
        )
        .is_ok();
        let _ = windows::Win32::Foundation::CloseHandle(handle);
        if !ok || len == 0 {
            return None;
        }
        let path = String::from_utf16_lossy(&buf[..len as usize]);
        path.rsplit(['\\', '/']).next().map(ToString::to_string)
    }
}

fn extract_exe_stem(app_hint: &str) -> String {
    let lower = app_hint.to_ascii_lowercase();
    if lower.contains("spotify") {
        return "spotify".into();
    }
    if lower.contains("yandex") {
        return "yandex".into();
    }
    if lower.contains("kopuz") {
        return "kopuz".into();
    }
    if lower.contains("aimp") {
        return "aimp".into();
    }
    if lower.contains("chrome") {
        return "chrome".into();
    }
    if lower.contains("firefox") {
        return "firefox".into();
    }
    if lower.contains("msedge") || lower.contains("edge") {
        return "msedge".into();
    }
    if lower.contains("foobar") {
        return "foobar".into();
    }
    if lower.contains("vlc") {
        return "vlc".into();
    }
    lower
        .rsplit(['\\', '/'])
        .next()
        .unwrap_or(&lower)
        .split('!')
        .next_back()
        .unwrap_or(&lower)
        .trim_end_matches(".exe")
        .to_string()
}
