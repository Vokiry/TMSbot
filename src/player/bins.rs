//! Managed `bin/` directory for plug-and-play `yt-dlp`, `deno`, and `mpv` detection/updating.

use std::ffi::OsString;
use std::fs;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;
use tracing::info;

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

#[derive(Debug, Clone)]
pub struct EngineStatus {
    pub yt_dlp_path: Option<String>,
    pub deno_path: Option<String>,
    pub mpv_path: Option<String>,
}

impl EngineStatus {
    pub fn summary(&self) -> String {
        let state = |p: &Option<String>| if p.is_some() { "OK" } else { "нет" };
        format!(
            "yt-dlp: {} · deno: {} · mpv: {}",
            state(&self.yt_dlp_path),
            state(&self.deno_path),
            state(&self.mpv_path)
        )
    }

    pub fn is_ready(&self) -> bool {
        self.yt_dlp_path.is_some() && self.mpv_path.is_some()
    }
}

pub fn bin_dir(config_dir: &Path) -> PathBuf {
    config_dir.join("bin")
}

pub fn exe_name(base: &str) -> String {
    if cfg!(windows) {
        format!("{base}.exe")
    } else {
        base.to_string()
    }
}

/// Prepend `bin_dir` (plus executable dir and cwd for portable drops) to `PATH`
/// so `yt-dlp` finds `deno` and `mpv` finds `yt-dlp`.
pub fn prepend_bin_to_path(bin_dir: &Path) -> OsString {
    let mut paths = vec![bin_dir.to_path_buf()];
    if let Ok(curr) = std::env::current_exe()
        && let Some(exe_dir) = curr.parent()
        && exe_dir != bin_dir
    {
        paths.push(exe_dir.to_path_buf());
    }
    if let Ok(cwd) = std::env::current_dir()
        && !paths.iter().any(|p| p == &cwd)
    {
        paths.push(cwd);
    }
    if let Some(existing) = std::env::var_os("PATH") {
        paths.extend(std::env::split_paths(&existing));
    }
    std::env::join_paths(paths).unwrap_or_else(|_| OsString::from(bin_dir))
}

async fn probe_tool(bin_dir: &Path, name: &str) -> Option<String> {
    let exe = exe_name(name);

    // 1. Managed <config_dir>/bin/
    let local = bin_dir.join(&exe);
    if local.exists() {
        return Some(local.to_string_lossy().into_owned());
    }

    // 2. Directory next to our own executable (portable folder where user drops mpv.exe)
    if let Ok(curr) = std::env::current_exe()
        && let Some(exe_dir) = curr.parent()
    {
        let sibling = exe_dir.join(&exe);
        if sibling.exists() {
            return Some(sibling.to_string_lossy().into_owned());
        }
    }

    // 3. Current working directory
    if let Ok(cwd) = std::env::current_dir() {
        let cwd_bin = cwd.join(&exe);
        if cwd_bin.exists() {
            return Some(cwd_bin.to_string_lossy().into_owned());
        }
    }

    // Check common Windows install locations for mpv (WinGet / Scoop / C:\tools)
    #[cfg(windows)]
    if name == "mpv" {
        if let Ok(local_app) = std::env::var("LOCALAPPDATA") {
            let winget = PathBuf::from(&local_app)
                .join("Microsoft")
                .join("WinGet")
                .join("Links")
                .join("mpv.exe");
            if winget.exists() {
                return Some(winget.to_string_lossy().into_owned());
            }
        }
        let tools_mpv = PathBuf::from(r"C:\tools\mpv.exe");
        if tools_mpv.exists() {
            return Some(tools_mpv.to_string_lossy().into_owned());
        }
    }

    let mut cmd = Command::new(name);
    cmd.arg("--version")
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(windows)]
    {
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    if tokio::time::timeout(Duration::from_secs(3), cmd.status())
        .await
        .is_ok_and(|r| r.is_ok_and(|s| s.success()))
    {
        Some(name.to_string())
    } else {
        None
    }
}

pub async fn check_engine_status(config_dir: &Path) -> EngineStatus {
    let dir = bin_dir(config_dir);
    let (yt_dlp_path, deno_path, mpv_path) = tokio::join!(
        probe_tool(&dir, "yt-dlp"),
        probe_tool(&dir, "deno"),
        probe_tool(&dir, "mpv"),
    );
    EngineStatus {
        yt_dlp_path,
        deno_path,
        mpv_path,
    }
}

/// Download/update official `yt-dlp` and `deno` binaries into `<config_dir>/bin/`.
/// On Windows, also attempts installing `mpv` via built-in `winget` if missing.
pub async fn download_or_update_engine(
    config_dir: &Path,
    proxy_url: Option<&str>,
) -> Result<String, String> {
    let dir = bin_dir(config_dir);
    fs::create_dir_all(&dir).map_err(|e| format!("Не удалось создать папку bin: {e}"))?;

    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(120))
        .user_agent(concat!("tmsbot/", env!("CARGO_PKG_VERSION")));
    if let Some(p) = proxy_url
        && !p.trim().is_empty()
        && let Ok(proxy) = reqwest::Proxy::all(p.trim())
    {
        builder = builder.proxy(proxy);
    } else {
        builder = builder.no_proxy();
    }
    let client = builder
        .build()
        .map_err(|e| format!("Ошибка HTTP-клиента: {e}"))?;

    // 1. Download latest yt-dlp
    let ytdlp_url = if cfg!(windows) {
        "https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp.exe"
    } else {
        "https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp"
    };
    let ytdlp_dest = dir.join(exe_name("yt-dlp"));
    info!("Скачиваю yt-dlp -> {}", ytdlp_dest.display());
    let bytes = client
        .get(ytdlp_url)
        .send()
        .await
        .map_err(|e| format!("Не удалось скачать yt-dlp: {e}"))?
        .error_for_status()
        .map_err(|e| format!("GitHub вернул ошибку для yt-dlp: {e}"))?
        .bytes()
        .await
        .map_err(|e| format!("Ошибка чтения yt-dlp: {e}"))?;
    let ytdlp_tmp = dir.join(format!("{}.tmp", exe_name("yt-dlp")));
    fs::write(&ytdlp_tmp, &bytes).map_err(|e| format!("Ошибка записи yt-dlp: {e}"))?;
    make_executable(&ytdlp_tmp);
    fs::rename(&ytdlp_tmp, &ytdlp_dest).map_err(|e| {
        let _ = fs::remove_file(&ytdlp_tmp);
        format!("Ошибка замены yt-dlp: {e}")
    })?;

    // 2. Download latest deno
    let deno_url = if cfg!(windows) {
        "https://github.com/denoland/deno/releases/latest/download/deno-x86_64-pc-windows-msvc.zip"
    } else {
        "https://github.com/denoland/deno/releases/latest/download/deno-x86_64-unknown-linux-gnu.zip"
    };
    let deno_dest = dir.join(exe_name("deno"));
    info!("Скачиваю deno -> {}", deno_dest.display());
    let zip_bytes = client
        .get(deno_url)
        .send()
        .await
        .map_err(|e| format!("Не удалось скачать deno: {e}"))?
        .error_for_status()
        .map_err(|e| format!("GitHub вернул ошибку для deno: {e}"))?
        .bytes()
        .await
        .map_err(|e| format!("Ошибка чтения deno: {e}"))?;

    extract_single_binary_from_zip(&zip_bytes, &exe_name("deno"), &deno_dest)?;
    make_executable(&deno_dest);

    // 3. On Windows, if mpv is missing, attempt one-click install via built-in winget
    let status = check_engine_status(config_dir).await;
    #[cfg(windows)]
    let status = if status.mpv_path.is_none() {
        info!("mpv не найден — пробую установить через winget...");
        let mut wg = Command::new("winget");
        wg.args([
            "install",
            "--id=Shinchiro.Mpv",
            "-e",
            "--silent",
            "--accept-source-agreements",
            "--accept-package-agreements",
        ])
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(CREATE_NO_WINDOW);
        let _ = tokio::time::timeout(Duration::from_secs(180), wg.status()).await;
        check_engine_status(config_dir).await
    } else {
        status
    };

    if status.mpv_path.is_none() {
        Ok(format!(
            "yt-dlp и deno обновлены. Установите mpv или положите {} в {}",
            exe_name("mpv"),
            dir.display()
        ))
    } else {
        Ok("yt-dlp, deno и mpv готовы к работе".to_string())
    }
}

fn extract_single_binary_from_zip(
    zip_bytes: &[u8],
    target_filename: &str,
    dest: &Path,
) -> Result<(), String> {
    let reader = Cursor::new(zip_bytes);
    let mut archive =
        zip::ZipArchive::new(reader).map_err(|e| format!("Ошибка распаковки ZIP: {e}"))?;
    let tmp = dest.with_extension("tmp");
    for i in 0..archive.len() {
        let mut file = archive
            .by_index(i)
            .map_err(|e| format!("Ошибка чтения архива: {e}"))?;
        if file.name().is_ok_and(|n| n.ends_with(target_filename)) {
            {
                let mut out =
                    fs::File::create(&tmp).map_err(|e| format!("Ошибка создания файла: {e}"))?;
                std::io::copy(&mut file, &mut out)
                    .map_err(|e| format!("Ошибка распаковки бинарника: {e}"))?;
            }
            make_executable(&tmp);
            fs::rename(&tmp, dest).map_err(|e| {
                let _ = fs::remove_file(&tmp);
                format!("Ошибка замены файла: {e}")
            })?;
            return Ok(());
        }
    }
    Err(format!("Файл {target_filename} не найден внутри ZIP-архива"))
}

#[cfg(unix)]
fn make_executable(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(meta) = fs::metadata(path) {
        let mut perms = meta.permissions();
        perms.set_mode(0o755);
        let _ = fs::set_permissions(path, perms);
    }
}

#[cfg(not(unix))]
fn make_executable(_path: &Path) {}
