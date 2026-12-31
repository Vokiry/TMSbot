//! Zero-dependency rotating file writer for `tracing-subscriber` (`tmsbot.log` + `tmsbot.log.1`).

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tracing_subscriber::fmt::MakeWriter;

pub const DEFAULT_MAX_LOG_BYTES: u64 = 2 * 1024 * 1024; // 2 MiB

struct RotatingInner {
    path: PathBuf,
    backup_path: PathBuf,
    max_bytes: u64,
    current_size: u64,
    file: Option<File>,
}

impl RotatingInner {
    fn open_current(&mut self) -> io::Result<()> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        self.current_size = file.metadata().map(|m| m.len()).unwrap_or(0);
        self.file = Some(file);
        Ok(())
    }

    fn rotate(&mut self) {
        self.file = None;
        // Remove existing backup first so `fs::rename` succeeds on Windows too.
        let _ = fs::remove_file(&self.backup_path);
        let _ = fs::rename(&self.path, &self.backup_path);
        self.current_size = 0;
        let _ = self.open_current();
    }

    fn write_bytes(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.file.is_none() {
            self.open_current()?;
        }
        if self.current_size > 0 && self.current_size + buf.len() as u64 >= self.max_bytes {
            self.rotate();
        }
        if let Some(ref mut f) = self.file {
            let written = f.write(buf)?;
            self.current_size = self.current_size.saturating_add(written as u64);
            Ok(written)
        } else {
            Ok(buf.len())
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        if let Some(ref mut f) = self.file {
            f.flush()?;
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct RotatingFileWriter {
    inner: Arc<Mutex<RotatingInner>>,
}

impl RotatingFileWriter {
    pub fn new(path: impl Into<PathBuf>, max_bytes: u64) -> io::Result<Self> {
        let path = path.into();
        let backup_path = backup_path_for(&path);
        let mut inner = RotatingInner {
            path,
            backup_path,
            max_bytes: max_bytes.max(1024),
            current_size: 0,
            file: None,
        };
        inner.open_current()?;
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
        })
    }
}

fn backup_path_for(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".1");
    PathBuf::from(name)
}

pub struct RotatingWriterHandle(Arc<Mutex<RotatingInner>>);

impl Write for RotatingWriterHandle {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Ok(mut inner) = self.0.lock() {
            inner.write_bytes(buf)
        } else {
            Ok(buf.len())
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        if let Ok(mut inner) = self.0.lock() {
            inner.flush()
        } else {
            Ok(())
        }
    }
}

impl<'a> MakeWriter<'a> for RotatingFileWriter {
    type Writer = RotatingWriterHandle;

    fn make_writer(&'a self) -> Self::Writer {
        RotatingWriterHandle(Arc::clone(&self.inner))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rotates_log_file_when_threshold_is_exceeded() {
        let dir = std::env::temp_dir().join("tmsbot_logging_test");
        let _ = fs::remove_dir_all(&dir);
        let log_path = dir.join("tmsbot.log");
        let backup_path = dir.join("tmsbot.log.1");

        let writer = RotatingFileWriter::new(&log_path, 1024).expect("create writer");
        let chunk = vec![b'a'; 600];
        {
            let mut w = writer.make_writer();
            w.write_all(&chunk).unwrap();
            w.flush().unwrap();
        }
        assert!(log_path.exists());
        assert!(!backup_path.exists());

        {
            let mut w = writer.make_writer();
            w.write_all(&chunk).unwrap();
            w.flush().unwrap();
        }
        assert!(backup_path.exists());
        assert_eq!(fs::metadata(&backup_path).unwrap().len(), 600);
        assert_eq!(fs::metadata(&log_path).unwrap().len(), 600);

        let _ = fs::remove_dir_all(&dir);
    }
}
