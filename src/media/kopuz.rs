//! Native Kopuz controller via `kopuzctl` (cross-platform, zero popup windows on Windows).

use serde_json::Value;
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;
const KOPUZ_TIMEOUT: Duration = Duration::from_secs(3);

fn build_cmd(kopuzctl_path: &str, args: &[&str]) -> Command {
    let mut cmd = Command::new(kopuzctl_path);
    cmd.args(args)
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(windows)]
    {
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    cmd
}

/// Returns `Some(is_playing)` if Kopuz is reachable, or `None` if `kopuzctl` is absent/stopped.
pub async fn probe_status(kopuzctl_path: &str) -> Option<bool> {
    if kopuzctl_path.trim().is_empty() {
        return None;
    }
    let output = tokio::time::timeout(
        KOPUZ_TIMEOUT,
        build_cmd(kopuzctl_path, &["status", "--json"]).output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output.status.success() {
        return None;
    }
    let json: Value = serde_json::from_slice(&output.stdout).ok()?;
    let phase = json.get("phase").and_then(Value::as_str).unwrap_or("stopped");
    Some(!matches!(phase, "stopped" | "paused"))
}

pub async fn pause(kopuzctl_path: &str) -> bool {
    tokio::time::timeout(KOPUZ_TIMEOUT, build_cmd(kopuzctl_path, &["pause"]).output())
        .await
        .is_ok_and(|r| r.is_ok_and(|o| o.status.success()))
}

pub async fn play(kopuzctl_path: &str) -> bool {
    tokio::time::timeout(KOPUZ_TIMEOUT, build_cmd(kopuzctl_path, &["play"]).output())
        .await
        .is_ok_and(|r| r.is_ok_and(|o| o.status.success()))
}
