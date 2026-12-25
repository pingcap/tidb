// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `gopkg.in/natefinch/lumberjack.v2` v2.2.1 with `LocalTime: true`, the
//! rotating writer behind `pingcap/log`'s `initFileLog`: size-based rotation
//! with timestamped backups, retention by count and age, and optional gzip
//! compression of the backups.

use std::fs::{File, Metadata, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tidb_goruntime::go_syscall::errno_text;

use crate::FileLogConfig;

const MEGABYTE: i64 = 1024 * 1024;
/// lumberjack `backupTimeFormat` (`2006-01-02T15-04-05.000`).
const BACKUP_TIME_FORMAT: &str = "%Y-%m-%dT%H-%M-%S%.3f";
const COMPRESS_SUFFIX: &str = ".gz";

/// lumberjack `Logger`: the file itself is opened on the first write.
pub struct RotatingFile {
    file: Option<File>,
    size: i64,
    max_bytes: i64,
    backups: Arc<Backups>,
    /// `millCh`, once the thread behind it runs.
    mill_ch: Option<tidb_goruntime::chan::Sender<()>>,
}

/// What `millRun` reads of the `Logger`.
struct Backups {
    path: PathBuf,
    max_backups: i64,
    max_days: i64,
    compress: bool,
}

/// `pingcap/log.initFileLog`: checks the configured file, so that a sink that
/// would lose every line is refused here and not at the first write.
///
/// # Errors
/// The directory or the file cannot be used, or the compression is unknown.
pub fn init_file_log(config: &FileLogConfig) -> io::Result<RotatingFile> {
    let path = Path::new(&config.filename);
    make_dirs(log_dir(path)).map_err(|error| context("cannot create log directory", &error))?;
    match std::fs::metadata(path) {
        Ok(metadata) if metadata.is_dir() => {
            return Err(io::Error::other("can't use directory as log file name"));
        }
        Ok(_) => {
            OpenOptions::new()
                .append(true)
                .open(path)
                .map_err(|error| path_context("can't write to log file", "open", path, &error))?;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            File::create(path).map_err(|error| path_context("can't create log file", "open", path, &error))?;
            // Remove the empty file since lumberjack will create it.
            let _ = std::fs::remove_file(path);
        }
        Err(error) => return Err(path_context("error checking log file", "stat", path, &error)),
    }
    let max_size = if config.max_size == 0 { crate::DEFAULT_LOG_MAX_SIZE } else { config.max_size };
    let compress = match config.compression.as_str() {
        "" => false,
        "gzip" => true,
        other => return Err(io::Error::other(format!("can't set compression to `{other}`"))),
    };
    Ok(RotatingFile {
        file: None,
        size: 0,
        max_bytes: max_size.saturating_mul(MEGABYTE),
        backups: Arc::new(Backups {
            path: path.to_path_buf(),
            max_backups: config.max_backups,
            max_days: config.max_days,
            compress,
        }),
        mill_ch: None,
    })
}

impl RotatingFile {
    /// lumberjack `Write`: a write larger than the maximum size is refused,
    /// and a write that would exceed it rotates the file first.
    ///
    /// # Errors
    /// The file cannot be opened, rotated or written.
    pub fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        let write_len = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
        if write_len > self.max_bytes {
            return Err(io::Error::other(format!(
                "write length {write_len} exceeds maximum file size {}",
                self.max_bytes
            )));
        }
        if self.file.is_none() {
            self.open_existing_or_new(write_len)?;
        }
        if self.size + write_len > self.max_bytes {
            self.rotate()?;
        }
        if let Some(file) = &mut self.file {
            file.write_all(bytes)?;
            self.size += write_len;
        }
        Ok(())
    }

    /// lumberjack `openExistingOrNew`.
    fn open_existing_or_new(&mut self, write_len: i64) -> io::Result<()> {
        self.mill();
        let path = &self.backups.path;
        let info = match std::fs::metadata(path) {
            Ok(info) => info,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return self.open_new(),
            Err(error) => return Err(path_context("error getting log file info", "stat", path, &error)),
        };
        let size = i64::try_from(info.len()).unwrap_or(i64::MAX);
        if size.saturating_add(write_len) >= self.max_bytes {
            return self.rotate();
        }
        match OpenOptions::new().append(true).open(path) {
            Ok(file) => {
                self.file = Some(file);
                self.size = size;
                Ok(())
            }
            // lumberjack ignores a failed reopen and starts a new file.
            Err(_) => self.open_new(),
        }
    }

    /// lumberjack `rotate`.
    fn rotate(&mut self) -> io::Result<()> {
        self.file = None;
        self.open_new()?;
        self.mill();
        Ok(())
    }

    /// lumberjack `openNew`: moves an existing file to its backup name, then
    /// creates the log with the old file's mode and owner.
    fn open_new(&mut self) -> io::Result<()> {
        let path = &self.backups.path;
        make_dirs(log_dir(path)).map_err(|error| context("can't make directories for new logfile", &error))?;
        let mut mode = 0o600;
        if let Ok(info) = std::fs::metadata(path) {
            mode = file_mode(&info);
            let backup = backup_name(path);
            std::fs::rename(path, &backup).map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!(
                        "can't rename log file: rename {} {}: {}",
                        path.display(),
                        backup.display(),
                        errno_text(&error)
                    ),
                )
            })?;
            chown(path, &info)?;
        }
        let file = open_truncated(path, mode).map_err(|error| path_context("can't open new logfile", "open", path, &error))?;
        self.file = Some(file);
        self.size = 0;
        Ok(())
    }

    /// lumberjack `mill`: old files are compressed and removed off the
    /// writer's thread, which holds the log's lock.
    fn mill(&mut self) {
        let mill_ch = self.mill_ch.get_or_insert_with(|| {
            let (sender, receiver) = tidb_goruntime::chan::bounded(1);
            let backups = Arc::clone(&self.backups);
            tidb_goruntime::go::spawn_os_thread(move || {
                while receiver.recv().is_ok() {
                    backups.mill_run_once();
                }
            });
            sender
        });
        let _ = mill_ch.try_send(());
    }
}

impl Backups {
    /// lumberjack `millRunOnce`: drops backups beyond `max_backups`, then those
    /// older than `max_days`, and compresses the rest.
    fn mill_run_once(&self) {
        if self.max_backups == 0 && self.max_days == 0 && !self.compress {
            return;
        }
        let mut files = self.old_log_files();
        let mut remove = Vec::new();
        let max_backups = usize::try_from(self.max_backups).unwrap_or(0);
        if max_backups > 0 && max_backups < files.len() {
            let mut preserved = std::collections::HashSet::new();
            files.retain(|(name, _)| {
                // Only count the uncompressed or the compressed file, not both.
                preserved.insert(name.strip_suffix(COMPRESS_SUFFIX).unwrap_or(name).to_owned());
                let keep = preserved.len() <= max_backups;
                if !keep {
                    remove.push(name.clone());
                }
                keep
            });
        }
        if self.max_days > 0 {
            let cutoff = chrono::Utc::now() - chrono::Duration::days(self.max_days);
            files.retain(|(name, timestamp)| {
                let keep = *timestamp >= cutoff;
                if !keep {
                    remove.push(name.clone());
                }
                keep
            });
        }
        let dir = log_dir(&self.path);
        for name in remove {
            let _ = std::fs::remove_file(dir.join(name));
        }
        if self.compress {
            for (name, _) in files {
                if !name.ends_with(COMPRESS_SUFFIX) {
                    let _ = compress_log_file(&dir.join(&name), &dir.join(format!("{name}{COMPRESS_SUFFIX}")));
                }
            }
        }
    }

    /// lumberjack `oldLogFiles`, newest first. `time.Parse` reads the stamp as
    /// UTC although `LocalTime` wrote it in local time; the age cutoff compares
    /// those instants, exactly like the source. A name whose stamp does not
    /// parse was not written by lumberjack and is no backup.
    fn old_log_files(&self) -> Vec<(String, chrono::DateTime<chrono::Utc>)> {
        let Ok(entries) = std::fs::read_dir(log_dir(&self.path)) else {
            return Vec::new();
        };
        let (prefix, ext) = prefix_and_ext(&self.path);
        let compressed_ext = format!("{ext}{COMPRESS_SUFFIX}");
        let mut files: Vec<_> = entries
            .flatten()
            .filter(|entry| entry.file_type().is_ok_and(|kind| !kind.is_dir()))
            .filter_map(|entry| {
                let name = entry.file_name().to_str()?.to_owned();
                let timestamp =
                    time_from_name(&name, &prefix, &ext).or_else(|| time_from_name(&name, &prefix, &compressed_ext))?;
                Some((name, timestamp))
            })
            .collect();
        files.sort_by_key(|(_, timestamp)| std::cmp::Reverse(*timestamp));
        files
    }
}

/// lumberjack `timeFromName`.
fn time_from_name(name: &str, prefix: &str, ext: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    let timestamp = name.strip_prefix(prefix)?.strip_suffix(ext)?;
    chrono::NaiveDateTime::parse_from_str(timestamp, BACKUP_TIME_FORMAT).ok().map(|naive| naive.and_utc())
}

/// lumberjack `backupName`.
fn backup_name(path: &Path) -> PathBuf {
    let (prefix, ext) = prefix_and_ext(path);
    path.with_file_name(format!("{prefix}{}{ext}", chrono::Local::now().format(BACKUP_TIME_FORMAT)))
}

/// lumberjack `prefixAndExt`: the prefix ends in `-`, the extension starts at
/// the last `.` (Go `filepath.Ext`).
fn prefix_and_ext(path: &Path) -> (String, String) {
    let name = path.file_name().map(|name| name.to_string_lossy().into_owned()).unwrap_or_default();
    let (stem, ext) = name.split_at(name.rfind('.').unwrap_or(name.len()));
    (format!("{stem}-"), ext.to_owned())
}

/// Go `filepath.Dir`.
fn log_dir(path: &Path) -> &Path {
    path.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."))
}

/// Go `os.MkdirAll(dir, 0755)`.
fn make_dirs(dir: &Path) -> io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o755);
    builder
        .create(dir)
        .map_err(|error| io::Error::new(error.kind(), format!("mkdir {}: {}", dir.display(), errno_text(&error))))
}

/// Go `fmt.Errorf("<what>: %w", err)`.
fn context(what: &str, error: &io::Error) -> io::Error {
    io::Error::new(error.kind(), format!("{what}: {error}"))
}

/// [`context`] around a Go `*fs.PathError`.
fn path_context(what: &str, op: &str, path: &Path, error: &io::Error) -> io::Error {
    io::Error::new(error.kind(), format!("{what}: {op} {}: {}", path.display(), errno_text(error)))
}

#[cfg(unix)]
fn file_mode(info: &Metadata) -> u32 {
    std::os::unix::fs::PermissionsExt::mode(&info.permissions()) & 0o7777
}

#[cfg(not(unix))]
fn file_mode(_info: &Metadata) -> u32 {
    0o600
}

fn open_truncated(path: &Path, mode: u32) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.create(true).write(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, mode);
    #[cfg(not(unix))]
    let _ = mode;
    options.open(path)
}

/// lumberjack `chown`: a no-op anywhere but on Linux.
#[cfg(target_os = "linux")]
fn chown(path: &Path, info: &Metadata) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt as _;
    open_truncated(path, file_mode(info))?;
    std::os::unix::fs::chown(path, Some(info.uid()), Some(info.gid()))
}

#[cfg(not(target_os = "linux"))]
#[expect(clippy::unnecessary_wraps, reason = "Linux's can fail")]
fn chown(_path: &Path, _info: &Metadata) -> io::Result<()> {
    Ok(())
}

/// lumberjack `compressLogFile`: a leftover `dst` is a failed attempt's and is
/// overwritten; the source goes only once the copy is complete.
fn compress_log_file(src: &Path, dst: &Path) -> io::Result<()> {
    let mut input = File::open(src)?;
    let info = input.metadata()?;
    chown(dst, &info)?;
    let output = open_truncated(dst, file_mode(&info))?;
    let mut encoder = flate2::write::GzEncoder::new(output, flate2::Compression::default());
    if let Err(error) = io::copy(&mut input, &mut encoder).and_then(|_| encoder.finish()) {
        let _ = std::fs::remove_file(dst);
        return Err(error);
    }
    std::fs::remove_file(src)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fresh_dir(name: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("tidb_lumberjack_{name}_{}_{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn open(filename: &Path, set: impl FnOnce(&mut FileLogConfig)) -> RotatingFile {
        let mut config =
            FileLogConfig { filename: filename.to_string_lossy().into_owned(), max_size: 1, ..Default::default() };
        set(&mut config);
        init_file_log(&config).unwrap()
    }

    /// lumberjack `TestAutoRotate`, `TestFirstWriteRotate`, `TestWriteTooLong`:
    /// opening a file that a write would fill rotates it (`>=`), an open file
    /// rotates only when a write would exceed the maximum (`>`).
    #[test]
    fn rotation_thresholds_follow_lumberjack() {
        let dir = fresh_dir("threshold");
        let filename = dir.join("tidb.log");
        let max = 1024 * 1024;
        let mut sink = open(&filename, |_| {});
        assert!(!filename.exists(), "the log is created by the first write");
        std::fs::write(&filename, vec![b'a'; max - 4]).unwrap();
        sink.write(b"bbbb").unwrap();
        let backups =
            || std::fs::read_dir(&dir).unwrap().flatten().filter(|entry| entry.file_name() != "tidb.log").count();
        assert_eq!(backups(), 1, "size + len >= max rotates on open");
        assert_eq!(std::fs::read(&filename).unwrap(), b"bbbb");

        sink.write(&vec![b'c'; max - 4]).unwrap();
        assert_eq!(backups(), 1);
        assert_eq!(std::fs::metadata(&filename).unwrap().len(), max as u64);
        // Backup names carry milliseconds: a second rotation in the same
        // millisecond reuses the first backup's name, as lumberjack's does.
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(2));
        sink.write(b"d").unwrap();
        assert_eq!(backups(), 2, "size + len > max rotates");

        let error = sink.write(&vec![b'e'; max + 1]).unwrap_err();
        assert_eq!(error.to_string(), format!("write length {} exceeds maximum file size {max}", max + 1));
        assert_eq!(backups(), 2);
        assert_eq!(std::fs::read(&filename).unwrap(), b"d");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// lumberjack `TestMaxBackups`, `TestMaxAge`: a plain and a compressed copy
    /// count as one backup, and a file or directory lumberjack did not write
    /// is kept, however much its name looks like a backup's.
    #[test]
    fn only_lumberjack_backups_are_removed() {
        let dir = fresh_dir("backups");
        let filename = dir.join("tidb.log");
        let old = ["tidb-2026-01-01T00-00-00.000.log", "tidb-2025-01-01T00-00-00.000.log"];
        let kept = [
            "tidb-2026-01-02T00-00-00.000.log",
            "tidb-2026-01-03T00-00-00.000.log",
            "tidb-2026-01-03T00-00-00.000.log.gz",
        ];
        let others = ["tidb-slow.log", "tidb-2026-01-01.log", "tidb.log.bak"];
        for name in old.iter().chain(&kept).chain(&others) {
            std::fs::write(dir.join(name), name).unwrap();
        }
        std::fs::create_dir(dir.join("tidb-2020-01-01T00-00-00.000.log")).unwrap();
        let left = |sink: RotatingFile| {
            sink.backups.mill_run_once();
            let mut names: Vec<String> = std::fs::read_dir(&dir)
                .unwrap()
                .flatten()
                .map(|entry| entry.file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        };
        let mut want = vec!["tidb-2020-01-01T00-00-00.000.log"];
        want.extend(kept.iter().chain(&others));
        want.sort_unstable();
        assert_eq!(left(open(&filename, |config| config.max_backups = 2)), want);
        want.retain(|name| !kept.contains(name));
        // Every stamp above is older than a day.
        assert_eq!(left(open(&filename, |config| config.max_days = 1)), want);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// lumberjack `TestCompressOnRotate`: the backup is compressed after the
    /// write returned, and only the compressed copy stays.
    #[test]
    fn backups_are_compressed_behind_the_writer() {
        use std::io::Read as _;
        let dir = fresh_dir("compress");
        let filename = dir.join("tidb.log");
        std::fs::write(&filename, vec![b'a'; 1024 * 1024]).unwrap();
        let mut sink = open(&filename, |config| config.compression = "gzip".to_owned());
        sink.write(b"next").unwrap();
        let backup = || {
            std::fs::read_dir(&dir)
                .unwrap()
                .flatten()
                .map(|entry| entry.path())
                .filter(|path| *path != filename)
                .collect::<Vec<_>>()
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !matches!(&backup()[..], [one] if one.to_string_lossy().ends_with(".log.gz")) {
            assert!(std::time::Instant::now() < deadline, "{:?}", backup());
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(5));
        }
        let mut text = Vec::new();
        flate2::read::GzDecoder::new(File::open(&backup()[0]).unwrap()).read_to_end(&mut text).unwrap();
        assert_eq!(text, vec![b'a'; 1024 * 1024]);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
