//! Managed `bin/` directory for plug-and-play `yt-dlp`, `deno`, and `mpv` detection/updating.

use sha2::{Digest, Sha256};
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
    pub ffmpeg_path: Option<String>,
}

impl EngineStatus {
    pub fn summary(&self) -> String {
        let state = |p: &Option<String>| if p.is_some() { "OK" } else { "нет" };
        let mut s = format!(
            "yt-dlp: {} · deno: {} · mpv: {}",
            state(&self.yt_dlp_path),
            state(&self.deno_path),
            state(&self.mpv_path)
        );
        if self.ffmpeg_path.is_some() {
            s.push_str(" · ffmpeg: OK");
        }
        s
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

    // Check common Windows install locations for mpv / ffmpeg (WinGet / Scoop / C:\tools)
    #[cfg(windows)]
    if name == "mpv" || name == "ffmpeg" {
        if let Ok(local_app) = std::env::var("LOCALAPPDATA") {
            let winget = PathBuf::from(&local_app)
                .join("Microsoft")
                .join("WinGet")
                .join("Links")
                .join(&exe);
            if winget.exists() {
                return Some(winget.to_string_lossy().into_owned());
            }
        }
        let tools_bin = PathBuf::from(r"C:\tools").join(&exe);
        if tools_bin.exists() {
            return Some(tools_bin.to_string_lossy().into_owned());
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
    let (yt_dlp_path, deno_path, mpv_path, ffmpeg_path) = tokio::join!(
        probe_tool(&dir, "yt-dlp"),
        probe_tool(&dir, "deno"),
        probe_tool(&dir, "mpv"),
        probe_tool(&dir, "ffmpeg"),
    );
    EngineStatus {
        yt_dlp_path,
        deno_path,
        mpv_path,
        ffmpeg_path,
    }
}

fn is_hex_sha256(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn asset_basename(path: &str) -> &str {
    path.trim()
        .trim_start_matches('*')
        .trim_start_matches("./")
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(path)
}

/// Extract the expected lowercase SHA-256 hex digest for `filename` from either:
/// - GNU/BSD checksum manifests (`<64-hex>  <filename>` or `<64-hex> *<filename>`)
/// - PowerShell `Get-FileHash | Format-List` (`Algorithm : SHA256`, `Hash : <64-HEX>`, `Path : ...`)
pub fn parse_sha256_for_asset(manifest: &str, filename: &str) -> Option<String> {
    // 1. GNU / BSD checksum format (yt-dlp SHA2-256SUMS, Linux deno .sha256sum)
    for line in manifest.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let Some(hash) = parts.next() else {
            continue;
        };
        let Some(raw_name) = parts.next() else {
            continue;
        };
        if is_hex_sha256(hash) && asset_basename(raw_name) == filename {
            return Some(hash.to_ascii_lowercase());
        }
    }

    // 2. PowerShell Get-FileHash Format-List format (Windows deno .sha256sum)
    let mut ps_hash: Option<String> = None;
    let mut ps_path: Option<String> = None;
    for line in manifest.lines() {
        let Some((key, val)) = line.split_once(':') else {
            continue;
        };
        let key_trimmed = key.trim();
        let val_trimmed = val.trim();
        if key_trimmed.eq_ignore_ascii_case("Hash") && is_hex_sha256(val_trimmed) {
            ps_hash = Some(val_trimmed.to_ascii_lowercase());
        } else if key_trimmed.eq_ignore_ascii_case("Path") && !val_trimmed.is_empty() {
            ps_path = Some(val_trimmed.to_string());
        }
    }
    if let Some(hash) = ps_hash {
        let path_matches = ps_path
            .as_deref()
            .is_none_or(|p| asset_basename(p) == filename);
        if path_matches {
            return Some(hash);
        }
    }

    None
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

pub fn verify_sha256(bytes: &[u8], expected_hex: &str, label: &str) -> Result<(), String> {
    let expected = expected_hex.trim().to_ascii_lowercase();
    if !is_hex_sha256(&expected) {
        return Err(format!("Некорректная контрольная сумма SHA-256 для {label}"));
    }
    let actual = sha256_hex(bytes);
    if actual != expected {
        return Err(format!(
            "Ошибка проверки SHA-256 для {label}: файл повреждён или подменён"
        ));
    }
    Ok(())
}

/// Download/update official `yt-dlp` and `deno` binaries into `<config_dir>/bin/`
/// with strict SHA-256 verification against upstream release checksums before writing to disk.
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

    // 1. Download latest yt-dlp + verify SHA-256 before writing
    let (ytdlp_asset, ytdlp_url) = if cfg!(windows) {
        (
            "yt-dlp.exe",
            "https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp.exe",
        )
    } else {
        (
            "yt-dlp",
            "https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp",
        )
    };
    let ytdlp_sums_url = "https://github.com/yt-dlp/yt-dlp/releases/latest/download/SHA2-256SUMS";
    let ytdlp_sums = client
        .get(ytdlp_sums_url)
        .send()
        .await
        .map_err(|e| format!("Не удалось скачать контрольные суммы yt-dlp: {e}"))?
        .error_for_status()
        .map_err(|e| format!("GitHub вернул ошибку для SHA2-256SUMS yt-dlp: {e}"))?
        .text()
        .await
        .map_err(|e| format!("Ошибка чтения контрольных сумм yt-dlp: {e}"))?;
    let ytdlp_expected = parse_sha256_for_asset(&ytdlp_sums, ytdlp_asset)
        .ok_or_else(|| format!("SHA-256 для {ytdlp_asset} не найден в манифесте yt-dlp"))?;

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
    verify_sha256(&bytes, &ytdlp_expected, ytdlp_asset)?;

    let ytdlp_tmp = dir.join(format!("{}.tmp", exe_name("yt-dlp")));
    fs::write(&ytdlp_tmp, &bytes).map_err(|e| format!("Ошибка записи yt-dlp: {e}"))?;
    make_executable(&ytdlp_tmp);
    fs::rename(&ytdlp_tmp, &ytdlp_dest).map_err(|e| {
        let _ = fs::remove_file(&ytdlp_tmp);
        format!("Ошибка замены yt-dlp: {e}")
    })?;

    // 2. Download latest deno + verify SHA-256 before unpacking
    let (deno_asset, deno_url) = if cfg!(windows) {
        (
            "deno-x86_64-pc-windows-msvc.zip",
            "https://github.com/denoland/deno/releases/latest/download/deno-x86_64-pc-windows-msvc.zip",
        )
    } else {
        (
            "deno-x86_64-unknown-linux-gnu.zip",
            "https://github.com/denoland/deno/releases/latest/download/deno-x86_64-unknown-linux-gnu.zip",
        )
    };
    let deno_sums_url = format!("{deno_url}.sha256sum");
    let deno_sums = client
        .get(&deno_sums_url)
        .send()
        .await
        .map_err(|e| format!("Не удалось скачать контрольную сумму deno: {e}"))?
        .error_for_status()
        .map_err(|e| format!("GitHub вернул ошибку для SHA-256 deno: {e}"))?
        .text()
        .await
        .map_err(|e| format!("Ошибка чтения контрольной суммы deno: {e}"))?;
    let deno_expected = parse_sha256_for_asset(&deno_sums, deno_asset)
        .ok_or_else(|| format!("SHA-256 для {deno_asset} не найден в манифесте deno"))?;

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
    verify_sha256(&zip_bytes, &deno_expected, deno_asset)?;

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_gnu_and_windows_powershell_sha256_manifests() {
        let ytdlp_sums = "\
57fb976d662123be366065e364f0f4a8924007c2988c7b1ca3b309201333cc7a  yt-dlp_linux
64dc23fcd1838b1c085d20b4e60c63add7d8847f93348f58f28dc91ddf9a07cf  yt-dlp
4ecf269cf8d492df9a1e5c8b52658a2b531bb18cb7739045229707fa3d8c76b6 *./yt-dlp.exe
";
        assert_eq!(
            parse_sha256_for_asset(ytdlp_sums, "yt-dlp").as_deref(),
            Some("64dc23fcd1838b1c085d20b4e60c63add7d8847f93348f58f28dc91ddf9a07cf")
        );
        assert_eq!(
            parse_sha256_for_asset(ytdlp_sums, "yt-dlp.exe").as_deref(),
            Some("4ecf269cf8d492df9a1e5c8b52658a2b531bb18cb7739045229707fa3d8c76b6")
        );
        assert_eq!(parse_sha256_for_asset(ytdlp_sums, "missing.exe"), None);

        let deno_linux = "8ce63c0f2940d01c56d01c24669876398f2308ace98791f0648e882e09cb2b63  deno-x86_64-unknown-linux-gnu.zip\n";
        assert_eq!(
            parse_sha256_for_asset(deno_linux, "deno-x86_64-unknown-linux-gnu.zip").as_deref(),
            Some("8ce63c0f2940d01c56d01c24669876398f2308ace98791f0648e882e09cb2b63")
        );

        let deno_win = "\r\nAlgorithm : SHA256\r\nHash      : A450F28DE01BCAD49005EB4A1963883E871C19A0A1F642292882E5D079F3482D\r\nPath      : C:\\a\\deno\\deno\\target\\release\\deno-x86_64-pc-windows-msvc.zip\r\n\r\n";
        assert_eq!(
            parse_sha256_for_asset(deno_win, "deno-x86_64-pc-windows-msvc.zip").as_deref(),
            Some("a450f28de01bcad49005eb4a1963883e871c19a0a1f642292882e5d079f3482d")
        );
        assert_eq!(
            parse_sha256_for_asset(deno_win, "other-archive.zip"),
            None
        );
    }

    #[test]
    fn verify_sha256_accepts_exact_bytes_and_rejects_tampering() {
        let payload = b"tmsbot-engine-check";
        let expected = sha256_hex(payload);
        assert!(verify_sha256(payload, &expected, "yt-dlp").is_ok());
        assert!(verify_sha256(b"tmsbot-engine-checl", &expected, "yt-dlp").is_err());
        assert!(verify_sha256(payload, "not-a-hash", "yt-dlp").is_err());
    }
}
