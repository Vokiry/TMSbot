//! Atomic OS-backed single-instance guard and existing-window focus notification.

use std::fs::OpenOptions;
use std::path::Path;
use std::time::Duration;
use tracing::warn;

/// Atomic OS-backed single-instance lock (`flock` on Unix, `LockFileEx` on Windows).
/// Automatically released by the OS on normal exit or crash.
pub struct SingleInstanceLock {
    _file: Option<std::fs::File>,
}

impl SingleInstanceLock {
    pub fn try_acquire(lock_path: &Path) -> Option<Self> {
        if let Some(parent) = lock_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let file = match OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)
        {
            Ok(f) => f,
            Err(err) => {
                warn!(
                    "Не удалось открыть lock-файл ({}): {err} — продолжаю без блокировки",
                    lock_path.display()
                );
                return Some(Self { _file: None });
            }
        };

        match file.try_lock() {
            Ok(()) => Some(Self { _file: Some(file) }),
            Err(std::fs::TryLockError::WouldBlock) => None,
            Err(std::fs::TryLockError::Error(err)) => {
                warn!(
                    "Ошибка OS lock ({}): {err} — продолжаю в fail-open режиме",
                    lock_path.display()
                );
                Some(Self { _file: Some(file) })
            }
        }
    }
}

/// Check whether another TMSbot instance is already listening on `127.0.0.1:port`.
/// If found, sends `POST /api/focus` so the existing window pops back from the tray/taskbar.
pub fn focus_existing_instance(rt: &tokio::runtime::Runtime, port: u16) -> bool {
    rt.block_on(async move {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_millis(450))
            .build()
            .ok()?;
        let resp = client
            .get(format!("http://127.0.0.1:{port}/api/ping"))
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let body: serde_json::Value = resp.json().await.ok()?;
        if body.get("app").and_then(|v| v.as_str()) == Some("tmsbot") {
            let _ = client
                .post(format!("http://127.0.0.1:{port}/api/focus"))
                .send()
                .await;
            Some(())
        } else {
            None
        }
    })
    .is_some()
}

/// Notify the user that TMSbot is already open (hidden in tray or minimized) before exiting.
pub fn notify_already_running() {
    #[cfg(windows)]
    {
        use windows::core::PCWSTR;
        use windows::Win32::UI::WindowsAndMessaging::{MessageBoxW, MB_ICONINFORMATION, MB_OK};

        let title: Vec<u16> = "TMSbot\0".encode_utf16().collect();
        let body: Vec<u16> = "TMSbot уже запущен.\n\nОкно программы восстановлено (проверьте системный трей или панель задач).\0"
            .encode_utf16()
            .collect();
        unsafe {
            MessageBoxW(
                None,
                PCWSTR(body.as_ptr()),
                PCWSTR(title.as_ptr()),
                MB_OK | MB_ICONINFORMATION,
            );
        }
    }

    #[cfg(not(windows))]
    {
        warn!("TMSbot уже запущен — отправлен сигнал восстановления окна в открытую копию.");
        let _ = std::process::Command::new("notify-send")
            .args([
                "TMSbot",
                "TMSbot уже запущен — окно восстановлено из трея/свёрнутого состояния.",
            ])
            .status();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_instance_lock_blocks_second_acquire_until_dropped() {
        let lock_path = std::env::temp_dir().join("tmsbot_single_instance_test.lock");
        let _ = std::fs::remove_file(&lock_path);

        let first = SingleInstanceLock::try_acquire(&lock_path).expect("first lock succeeds");
        assert!(SingleInstanceLock::try_acquire(&lock_path).is_none());
        drop(first);

        let second =
            SingleInstanceLock::try_acquire(&lock_path).expect("lock succeeds after drop");
        drop(second);
        let _ = std::fs::remove_file(&lock_path);
    }
}
