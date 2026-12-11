// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

//! Logger initialization, output sinks, buffering, rotation, and timeout
//! behavior transcreated from `log.go`.

use std::backtrace::Backtrace;
use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, TryLockError, Weak};
use std::time::{Duration, Instant};

use chrono::Local;
use flate2::write::GzEncoder;
use flate2::Compression;

use crate::config::SamplingConfig;
use crate::zap_text_core::{AtomicLevel, Core, TextIoCore, WriteSyncer};
use crate::{Config, Entry, Field, Level, TextEncoder};

type CallerFilter = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Name registered by the Go package for its text encoder.
pub const ZAP_ENCODING_NAME: &str = "pingcap-log";

/// Mutable runtime properties returned by logger initialization.
#[derive(Clone)]
pub struct ZapProperties {
    /// The core shared by the returned logger.
    pub core: TextIoCore,
    /// The dynamically adjustable level.
    pub level: AtomicLevel,
    /// Primary output.
    pub syncer: Arc<dyn WriteSyncer>,
    /// Internal-error output.
    pub error_syncer: Arc<dyn WriteSyncer>,
}

impl fmt::Debug for ZapProperties {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ZapProperties")
            .field("level", &self.level)
            .finish_non_exhaustive()
    }
}

/// Options applied to a cloned logger.
#[derive(Clone, Copy, Debug, Default)]
pub struct LoggerOptions {
    caller_skip: usize,
    stacktrace_level: Option<Level>,
}

impl LoggerOptions {
    /// Mirrors `zap.AddCallerSkip`.
    pub fn with_caller_skip(mut self, caller_skip: usize) -> Self {
        self.caller_skip = caller_skip;
        self
    }

    /// Mirrors `zap.AddStacktrace`.
    pub fn with_stacktrace_level(mut self, level: Level) -> Self {
        self.stacktrace_level = Some(level);
        self
    }
}

#[derive(Debug)]
struct SampleWindow {
    started: Instant,
    count: u64,
}

#[derive(Debug)]
struct Sampler {
    initial: u64,
    thereafter: u64,
    windows: Mutex<HashMap<(Level, String), SampleWindow>>,
}

impl Sampler {
    fn new(config: &SamplingConfig) -> Self {
        Self {
            initial: config.initial.max(0) as u64,
            thereafter: config.thereafter.max(0) as u64,
            windows: Mutex::new(HashMap::new()),
        }
    }

    fn enabled(&self, level: Level, message: &str) -> bool {
        let mut windows = self
            .windows
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let now = Instant::now();
        let window = windows
            .entry((level, message.to_owned()))
            .or_insert(SampleWindow {
                started: now,
                count: 0,
            });
        if now.duration_since(window.started) >= Duration::from_secs(1) {
            window.started = now;
            window.count = 0;
        }
        window.count += 1;
        window.count <= self.initial
            || (self.thereafter > 0
                && (window.count - self.initial).is_multiple_of(self.thereafter))
    }
}

/// A clonable structured logger.
#[derive(Clone)]
pub struct Logger {
    core: Arc<dyn Core>,
    error_output: Arc<dyn WriteSyncer>,
    name: String,
    caller_filter: Option<CallerFilter>,
    caller_enabled: bool,
    caller_skip: usize,
    stacktrace_level: Option<Level>,
    development: bool,
    sampler: Option<Arc<Sampler>>,
}

/// A convenience wrapper corresponding to zap's `SugaredLogger`.
#[derive(Clone, Debug)]
pub struct SugaredLogger(Logger);

impl SugaredLogger {
    /// Logs an unstructured debug message.
    #[track_caller]
    pub fn debug(&self, message: &str) {
        self.0.debug(message, &[]);
    }

    /// Logs an unstructured info message.
    #[track_caller]
    pub fn info(&self, message: &str) {
        self.0.info(message, &[]);
    }

    /// Logs an unstructured warning message.
    #[track_caller]
    pub fn warn(&self, message: &str) {
        self.0.warn(message, &[]);
    }

    /// Logs an unstructured error message.
    #[track_caller]
    pub fn error(&self, message: &str) {
        self.0.error(message, &[]);
    }

    /// Logs a formatted info message.
    #[track_caller]
    pub fn infof(&self, arguments: fmt::Arguments<'_>) {
        self.0.info(&arguments.to_string(), &[]);
    }

    /// Logs an info message with structured fields.
    #[track_caller]
    pub fn infow(&self, message: &str, fields: &[Field]) {
        self.0.info(message, fields);
    }

    /// Logs a debug message with structured fields.
    #[track_caller]
    pub fn debugw(&self, message: &str, fields: &[Field]) {
        self.0.debug(message, fields);
    }

    /// Logs a warning message with structured fields.
    #[track_caller]
    pub fn warnw(&self, message: &str, fields: &[Field]) {
        self.0.warn(message, fields);
    }

    /// Logs an error message with structured fields.
    #[track_caller]
    pub fn errorw(&self, message: &str, fields: &[Field]) {
        self.0.error(message, fields);
    }

    /// Logs and panics with `message`.
    #[track_caller]
    pub fn panic(&self, message: &str) -> ! {
        self.0.panic(message, &[])
    }

    /// Logs and exits the process with status 1.
    #[track_caller]
    pub fn fatal(&self, message: &str) -> ! {
        self.0.fatal(message, &[])
    }

    /// Flushes buffered output.
    pub fn sync(&self) -> io::Result<()> {
        self.0.sync()
    }
}

impl fmt::Debug for Logger {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Logger")
            .field("level", &self.core.level().get())
            .field("caller_enabled", &self.caller_enabled)
            .field("caller_skip", &self.caller_skip)
            .field("stacktrace_level", &self.stacktrace_level)
            .field("development", &self.development)
            .finish_non_exhaustive()
    }
}

impl Logger {
    /// zap `New(core)`: a logger over `core` with zap's defaults -- no
    /// caller, no stack traces, internal errors to stderr.
    pub fn new(core: Arc<dyn Core>) -> Logger {
        Logger {
            core,
            error_output: Arc::new(StderrSink),
            name: String::new(),
            caller_filter: None,
            caller_enabled: false,
            caller_skip: 0,
            stacktrace_level: None,
            development: false,
            sampler: None,
        }
    }

    /// The logger's core (zap `Core()`).
    pub fn core(&self) -> Arc<dyn Core> {
        Arc::clone(&self.core)
    }

    /// zap `WithOptions(zap.WrapCore(f))`: the logger over the core `f`
    /// makes of this one's.
    pub fn wrap_core(&self, f: impl FnOnce(Arc<dyn Core>) -> Arc<dyn Core>) -> Logger {
        let mut clone = self.clone();
        clone.core = f(Arc::clone(&self.core));
        clone
    }

    /// zap `Level()`: the minimum enabled level.
    pub fn level(&self) -> Level {
        self.core.level().get()
    }

    /// Returns a convenience wrapper for unstructured and `*w` logging.
    pub fn sugar(&self) -> SugaredLogger {
        SugaredLogger(self.clone())
    }

    /// Returns a child with structured context fields.
    pub fn with_fields(&self, fields: &[Field]) -> Self {
        let mut clone = self.clone();
        clone.core = self.core.with(fields);
        clone
    }

    /// Returns a child whose name appends `name` as a path segment.
    pub fn named(&self, name: &str) -> Self {
        let mut clone = self.clone();
        if !name.is_empty() {
            if !clone.name.is_empty() {
                clone.name.push('.');
            }
            clone.name.push_str(name);
        }
        clone
    }

    /// Returns a child which emits only callers accepted by `filter`.
    pub fn with_caller_filter(
        &self,
        filter: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Self {
        let mut clone = self.clone();
        clone.caller_filter = Some(Arc::new(filter));
        clone
    }

    /// Returns a child with zap-style options.
    pub fn with_options(&self, options: LoggerOptions) -> Self {
        let mut clone = self.clone();
        clone.caller_skip = clone.caller_skip.saturating_add(options.caller_skip);
        if let Some(level) = options.stacktrace_level {
            clone.stacktrace_level = Some(level);
        }
        clone
    }

    /// Returns the shared level controller.
    pub fn level_controller(&self) -> AtomicLevel {
        self.core.level()
    }

    /// Returns whether `level` passes the logger's level gate.
    pub fn enabled(&self, level: Level) -> bool {
        self.core.enabled(level)
    }

    /// Flushes buffered output.
    pub fn sync(&self) -> io::Result<()> {
        self.core.sync()
    }

    /// Logs at debug level.
    #[track_caller]
    pub fn debug(&self, message: &str, fields: &[Field]) {
        self.log_at(Level::Debug, message, fields);
    }

    /// Logs at info level.
    #[track_caller]
    pub fn info(&self, message: &str, fields: &[Field]) {
        self.log_at(Level::Info, message, fields);
    }

    /// Logs at warn level.
    #[track_caller]
    pub fn warn(&self, message: &str, fields: &[Field]) {
        self.log_at(Level::Warn, message, fields);
    }

    /// Logs at error level.
    #[track_caller]
    pub fn error(&self, message: &str, fields: &[Field]) {
        self.log_at(Level::Error, message, fields);
    }

    /// Logs and panics with `message`.
    #[track_caller]
    pub fn panic(&self, message: &str, fields: &[Field]) -> ! {
        self.log_at(Level::Panic, message, fields);
        panic!("{message}")
    }

    /// Logs and exits the process with status 1.
    #[track_caller]
    pub fn fatal(&self, message: &str, fields: &[Field]) -> ! {
        self.log_at(Level::Fatal, message, fields);
        let _ = self.sync();
        std::process::exit(1)
    }

    /// Logs at an explicitly selected level.
    #[track_caller]
    pub fn log_at(&self, level: Level, message: &str, fields: &[Field]) {
        let location = std::panic::Location::caller();
        self.log_at_caller(level, location.file(), location.line(), message, fields);
    }

    /// [`Self::log_at`] for an entry whose caller is `file:line` (one
    /// forwarded from another logging facade, which knows its own caller).
    pub fn log_at_caller(
        &self,
        level: Level,
        file: &str,
        line: u32,
        message: &str,
        fields: &[Field],
    ) {
        if !self.core.enabled(level) {
            return;
        }
        if self
            .caller_filter
            .as_ref()
            .is_some_and(|filter| !filter(file))
        {
            return;
        }
        if let Some(sampler) = &self.sampler {
            if !sampler.enabled(level, message) {
                return;
            }
        }
        let caller = if self.caller_enabled && self.caller_skip == 0 {
            Some((file.to_owned(), line))
        } else {
            None
        };
        let stack = self
            .stacktrace_level
            .filter(|threshold| level >= *threshold)
            .map(|_| Backtrace::force_capture().to_string())
            .unwrap_or_default();
        let entry = Entry {
            time: Local::now().fixed_offset(),
            level,
            logger_name: self.name.clone(),
            caller,
            message: message.to_owned(),
            stack,
        };
        if let Err(error) = self.core.write(&entry, fields) {
            let _ = self.error_output.write(format!("{error}\n").as_bytes());
        }
        if level == Level::DPanic && self.development {
            panic!("{message}");
        }
    }
}

/// Initializes a logger using stdout or the configured rotating file.
pub fn init_logger(config: &Config) -> Result<(Logger, ZapProperties), String> {
    let output: Arc<dyn WriteSyncer> = if config.file.filename.is_empty() {
        Arc::new(StdoutSink)
    } else {
        let file = Arc::new(FileSink::new(&config.file)?);
        if config.file.is_buffered {
            BufferedSyncer::wrap(
                file,
                config.file.buffer_size,
                config.file.buffer_flush_interval,
            )
        } else {
            file
        }
    };
    let error_output: Arc<dyn WriteSyncer> = if config.error_output_path.is_empty() {
        output.clone()
    } else {
        open_sink(&config.error_output_path)?
    };
    init_logger_with_write_syncer(config, output, error_output)
}

/// Initializes a logger for tests with an in-memory or custom sink.
pub fn init_test_logger<W>(sink: Arc<W>, config: &Config) -> Result<(Logger, ZapProperties), String>
where
    W: WriteSyncer,
{
    let output: Arc<dyn WriteSyncer> = sink;
    init_logger_with_write_syncer(config, output.clone(), output)
}

/// Initializes a logger with explicit output and error sinks.
pub fn init_logger_with_write_syncer(
    config: &Config,
    mut output: Arc<dyn WriteSyncer>,
    mut error_output: Arc<dyn WriteSyncer>,
) -> Result<(Logger, ZapProperties), String> {
    let level = Level::parse(&config.level)?;
    let encoder = TextEncoder::new(config)?;
    if config.timeout > 0 {
        output = TimeoutSyncer::wrap(output, config.timeout as u64, &config.timeout_action);
        error_output =
            TimeoutSyncer::wrap(error_output, config.timeout as u64, &config.timeout_action);
    }
    let atomic_level = AtomicLevel::new(level);
    let core = TextIoCore::new(encoder, output.clone(), atomic_level.clone());
    let stacktrace_level = if config.disable_stacktrace {
        None
    } else if config.development {
        Some(Level::Warn)
    } else {
        Some(Level::Error)
    };
    let logger = Logger {
        core: Arc::new(core.clone()),
        error_output: error_output.clone(),
        name: String::new(),
        caller_filter: None,
        caller_enabled: !config.disable_caller,
        caller_skip: 0,
        stacktrace_level,
        development: config.development,
        sampler: config
            .sampling
            .as_ref()
            .map(|sampling| Arc::new(Sampler::new(sampling))),
    };
    let properties = ZapProperties {
        core,
        level: atomic_level,
        syncer: output,
        error_syncer: error_output,
    };
    Ok((logger, properties))
}

fn open_sink(path: &str) -> Result<Arc<dyn WriteSyncer>, String> {
    match path {
        "stdout" => Ok(Arc::new(StdoutSink)),
        "stderr" => Ok(Arc::new(StderrSink)),
        path => Ok(Arc::new(PlainFileSink::new(path)?)),
    }
}

#[derive(Debug)]
struct StdoutSink;

impl WriteSyncer for StdoutSink {
    fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        let mut stdout = io::stdout().lock();
        stdout.write(bytes)
    }

    fn sync(&self) -> io::Result<()> {
        io::stdout().lock().flush()
    }
}

#[derive(Debug)]
struct StderrSink;

impl WriteSyncer for StderrSink {
    fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        let mut stderr = io::stderr().lock();
        stderr.write(bytes)
    }

    fn sync(&self) -> io::Result<()> {
        io::stderr().lock().flush()
    }
}

#[derive(Debug)]
struct PlainFileSink(Mutex<File>);

impl PlainFileSink {
    fn new(path: &str) -> Result<Self, String> {
        if let Some(parent) = Path::new(path).parent() {
            fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|error| error.to_string())?;
        Ok(Self(Mutex::new(file)))
    }
}

impl WriteSyncer for PlainFileSink {
    fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .write(bytes)
    }

    fn sync(&self) -> io::Result<()> {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .flush()
    }
}

/// In-memory test sink corresponding to `zap_test_logger.go`.
#[derive(Default, Debug)]
pub struct MemorySink(Mutex<Vec<u8>>);

impl MemorySink {
    /// Returns all captured bytes as lossily decoded UTF-8.
    pub fn string(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap_or_else(|error| error.into_inner()))
            .into_owned()
    }

    /// Returns the last encoded line without its newline.
    pub fn last_line(&self) -> Option<String> {
        self.string().lines().next_back().map(str::to_owned)
    }
}

impl WriteSyncer for MemorySink {
    fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .write(bytes)
    }
}

/// pingcap/log `lockWithTimeoutWrapper`.
struct TimeoutSyncer {
    inner: Arc<dyn WriteSyncer>,
    lock: Mutex<()>,
    timeout: Duration,
    /// `timeoutAction == LogTimeoutActionDiscard`.
    discard: bool,
    /// `timedOut`: a discarding writer timed out and has not taken the lock
    /// since, so it does not wait again.
    timed_out: std::sync::atomic::AtomicBool,
}

impl TimeoutSyncer {
    fn wrap(
        inner: Arc<dyn WriteSyncer>,
        timeout_seconds: u64,
        action: &str,
    ) -> Arc<dyn WriteSyncer> {
        Arc::new(Self {
            inner,
            lock: Mutex::new(()),
            timeout: Duration::from_secs(timeout_seconds),
            // `normalizeTimeoutAction`: anything but `discard` panics.
            discard: action == crate::config::LOG_TIMEOUT_ACTION_DISCARD,
            timed_out: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// `getLockOrBlock` and the operation, or `None` when the lock was not
    /// taken in time.
    fn with_lock<T>(
        &self,
        operation: impl FnOnce(&dyn WriteSyncer) -> io::Result<T>,
    ) -> Option<io::Result<T>> {
        use std::sync::atomic::Ordering::SeqCst;
        let run = |guard| {
            let _guard = guard;
            self.timed_out.store(false, SeqCst);
            Some(operation(self.inner.as_ref()))
        };
        if self.discard && self.timed_out.load(SeqCst) {
            return match self.lock.try_lock() {
                Ok(guard) => run(guard),
                Err(TryLockError::Poisoned(error)) => run(error.into_inner()),
                Err(TryLockError::WouldBlock) => None,
            };
        }
        let deadline = Instant::now() + self.timeout;
        loop {
            match self.lock.try_lock() {
                Ok(guard) => return run(guard),
                Err(TryLockError::Poisoned(error)) => return run(error.into_inner()),
                Err(TryLockError::WouldBlock) if Instant::now() >= deadline => return None,
                Err(TryLockError::WouldBlock) => std::thread::sleep(Duration::from_millis(10)),
            }
        }
    }
}

impl WriteSyncer for TimeoutSyncer {
    fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        self.with_lock(|inner| inner.write(bytes))
            .unwrap_or_else(|| {
                if self.discard {
                    self.timed_out
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    return Ok(bytes.len());
                }
                panic!(
                    "Timeout of {}s when trying to write log",
                    self.timeout.as_secs()
                )
            })
    }

    fn sync(&self) -> io::Result<()> {
        self.with_lock(WriteSyncer::sync).unwrap_or_else(|| {
            if self.discard {
                self.timed_out
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                return Ok(());
            }
            panic!(
                "Timeout of {}s when trying to sync log",
                self.timeout.as_secs()
            )
        })
    }
}

/// Wraps a sink with source-compatible concurrent-write timeout behavior.
pub fn lock_with_timeout<W>(sink: Arc<W>, timeout_seconds: u64) -> Arc<dyn WriteSyncer>
where
    W: WriteSyncer,
{
    let sink: Arc<dyn WriteSyncer> = sink;
    TimeoutSyncer::wrap(
        sink,
        timeout_seconds,
        crate::config::LOG_TIMEOUT_ACTION_PANIC,
    )
}

/// pingcap/log `LockWithTimeoutAction`: [`lock_with_timeout`] whose stuck
/// write/sync panics or, with `discard`, drops it and the writes that follow
/// until the lock is free again.
pub fn lock_with_timeout_action<W>(
    sink: Arc<W>,
    timeout_seconds: u64,
    action: &str,
) -> Arc<dyn WriteSyncer>
where
    W: WriteSyncer,
{
    let sink: Arc<dyn WriteSyncer> = sink;
    TimeoutSyncer::wrap(sink, timeout_seconds, action)
}

/// Wraps a file sink the way `InitLogger` does for `is-buffered` file
/// configs (zap `BufferedWriteSyncer` with `buffer-size` and
/// `buffer-flush-interval`; zero values take zap's 256KiB / 30s defaults).
pub fn buffered_write_syncer(
    sink: Arc<dyn WriteSyncer>,
    buffer_size: i64,
    buffer_flush_interval_ns: i64,
) -> Arc<dyn WriteSyncer> {
    BufferedSyncer::wrap(sink, buffer_size, buffer_flush_interval_ns)
}

#[derive(Debug)]
struct FileSinkState {
    sequence: u64,
}

#[derive(Debug)]
struct FileSink {
    filename: PathBuf,
    max_size: u64,
    max_days: i64,
    max_backups: i64,
    compress: bool,
    state: Mutex<FileSinkState>,
}

impl FileSink {
    fn new(config: &crate::FileLogConfig) -> Result<Self, String> {
        let filename = PathBuf::from(&config.filename);
        let parent = filename.parent().unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)
            .map_err(|error| format!("cannot create log directory: {error}"))?;
        ensure_writable_directory(parent)?;

        match fs::metadata(&filename) {
            Ok(metadata) if metadata.is_dir() => {
                return Err("can't use directory as log file name".to_owned());
            }
            Ok(metadata) => {
                ensure_writable_file(&filename, &metadata)?;
                OpenOptions::new()
                    .append(true)
                    .open(&filename)
                    .map_err(|error| format!("can't write to log file: {error}"))?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                File::create(&filename)
                    .map_err(|error| format!("can't create log file: {error}"))?;
                fs::remove_file(&filename).map_err(|error| error.to_string())?;
            }
            Err(error) => return Err(format!("error checking log file: {error}")),
        }

        let compress = match config.compression.as_str() {
            "" => false,
            "gzip" => true,
            other => return Err(format!("can't set compression to `{other}`")),
        };
        let max_size_mb = if config.max_size == 0 {
            crate::DEFAULT_LOG_MAX_SIZE
        } else {
            config.max_size
        };
        Ok(Self {
            filename,
            max_size: max_size_mb.max(1) as u64 * 1024 * 1024,
            max_days: config.max_days,
            max_backups: config.max_backups,
            compress,
            state: Mutex::new(FileSinkState { sequence: 0 }),
        })
    }

    fn rotate(&self, state: &mut FileSinkState) -> io::Result<()> {
        state.sequence += 1;
        // lumberjack names backups `<base>-<local timestamp><ext>` in the
        // `2006-01-02T15-04-05.000` format, and retention keys on that
        // parsed timestamp rather than file mtime.
        let timestamp = chrono::Local::now().format("%Y-%m-%dT%H-%M-%S%.3f");
        let (stem, ext) = split_ext(&self.filename);
        let rotated = self
            .filename
            .with_file_name(format!("{stem}-{timestamp}{ext}"));
        fs::rename(&self.filename, &rotated)?;
        if self.compress {
            let gzip_path = PathBuf::from(format!("{}.gz", rotated.display()));
            let mut input = File::open(&rotated)?;
            let output = File::create(&gzip_path)?;
            let mut encoder = GzEncoder::new(output, Compression::default());
            io::copy(&mut input, &mut encoder)?;
            encoder.finish()?;
            fs::remove_file(rotated)?;
        }
        self.cleanup_backups()
    }

    fn cleanup_backups(&self) -> io::Result<()> {
        // lumberjack only ever counts `<base>-<timestamp><ext>[.gz]` files
        // as backups, ordered by the PARSED timestamp (unparsable names are
        // the oldest), never sibling files that merely share the prefix.
        let parent = self.filename.parent().unwrap_or_else(|| Path::new("."));
        let base = self
            .filename
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
        let (stem, ext) = split_ext(&self.filename);
        let prefix = format!("{stem}-");
        let mut backups: Vec<(String, chrono::DateTime<chrono::Utc>)> = Vec::new();
        for entry in fs::read_dir(parent)?.filter_map(Result::ok) {
            let file_name = entry.file_name();
            let Some(name) = file_name.to_str() else {
                continue;
            };
            let Some(stamped) = name
                .strip_prefix(&prefix)
                .and_then(|rest| rest.strip_suffix(ext.as_str()))
                .map(|rest| rest.strip_suffix(".gz").unwrap_or(rest))
            else {
                continue;
            };
            let stamp = chrono::NaiveDateTime::parse_from_str(stamped, "%Y-%m-%dT%H-%M-%S%.f")
                .map_or(chrono::DateTime::<chrono::Utc>::MIN_UTC, |naive| {
                    use chrono::TimeZone as _;
                    chrono::Local
                        .from_local_datetime(&naive)
                        .single()
                        .unwrap_or_default()
                        .with_timezone(&chrono::Utc)
                });
            backups.push((name.to_owned(), stamp));
        }
        backups.sort_by_key(|(_, stamp)| *stamp);
        let cutoff = (self.max_days > 0)
            .then(|| {
                chrono::Local::now()
                    .with_timezone(&chrono::Utc)
                    .checked_sub_signed(chrono::Duration::days(self.max_days))
            })
            .flatten();
        let keep = if self.max_backups > 0 {
            self.max_backups as usize
        } else {
            usize::MAX
        };
        for (index, (name, stamp)) in backups.iter().enumerate() {
            let too_many = index + keep < backups.len();
            let too_old = cutoff.is_some_and(|cutoff| *stamp < cutoff);
            if too_many || too_old {
                fs::remove_file(parent.join(name))?;
            }
        }
        let _ = base;
        Ok(())
    }
}

/// Go `filepath.Ext` split: `(stem, ".ext")` for a log path.
fn split_ext(path: &Path) -> (String, String) {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    match name.rfind('.') {
        Some(index) => (name[..index].to_owned(), name[index..].to_owned()),
        None => (name.to_owned(), String::new()),
    }
}

impl WriteSyncer for FileSink {
    fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let current_size = fs::metadata(&self.filename)
            .map(|metadata| metadata.len())
            .unwrap_or(0);
        if current_size > 0 && current_size.saturating_add(bytes.len() as u64) > self.max_size {
            self.rotate(&mut state)?;
        }
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.filename)?
            .write(bytes)
    }

    fn sync(&self) -> io::Result<()> {
        match OpenOptions::new().append(true).open(&self.filename) {
            Ok(file) => file.sync_all(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }
}

#[cfg(unix)]
fn ensure_writable_directory(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;

    let mode = fs::metadata(path)
        .map_err(|error| error.to_string())?
        .permissions()
        .mode();
    if mode & 0o222 == 0 {
        return Err(format!("permission denied: {}", path.display()));
    }
    Ok(())
}

#[cfg(not(unix))]
fn ensure_writable_directory(_path: &Path) -> Result<(), String> {
    Ok(())
}

#[cfg(unix)]
fn ensure_writable_file(path: &Path, metadata: &fs::Metadata) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;

    if metadata.permissions().mode() & 0o222 == 0 {
        return Err(format!("permission denied: {}", path.display()));
    }
    Ok(())
}

#[cfg(not(unix))]
fn ensure_writable_file(_path: &Path, _metadata: &fs::Metadata) -> Result<(), String> {
    Ok(())
}

struct BufferedSyncer {
    inner: Arc<dyn WriteSyncer>,
    buffer: Mutex<Vec<u8>>,
    max_size: usize,
}

impl BufferedSyncer {
    fn wrap(
        inner: Arc<dyn WriteSyncer>,
        configured_size: i64,
        configured_interval_ns: i64,
    ) -> Arc<dyn WriteSyncer> {
        let max_size = if configured_size > 0 {
            configured_size as usize
        } else {
            256 * 1024
        };
        let interval = if configured_interval_ns > 0 {
            Duration::from_nanos(configured_interval_ns as u64)
        } else {
            Duration::from_secs(30)
        };
        let syncer = Arc::new(Self {
            inner,
            buffer: Mutex::new(Vec::with_capacity(max_size)),
            max_size,
        });
        let weak: Weak<Self> = Arc::downgrade(&syncer);
        std::thread::spawn(move || loop {
            std::thread::sleep(interval);
            let Some(syncer) = weak.upgrade() else {
                break;
            };
            let _ = syncer.flush();
        });
        syncer
    }

    fn flush(&self) -> io::Result<()> {
        let bytes = {
            let mut buffer = self
                .buffer
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if buffer.is_empty() {
                return self.inner.sync();
            }
            std::mem::take(&mut *buffer)
        };
        self.inner.write(&bytes)?;
        self.inner.sync()
    }
}

impl WriteSyncer for BufferedSyncer {
    fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() >= self.max_size {
            self.flush()?;
            return self.inner.write(bytes);
        }
        let should_flush = {
            let mut buffer = self
                .buffer
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            buffer.extend_from_slice(bytes);
            buffer.len() >= self.max_size
        };
        if should_flush {
            self.flush()?;
        }
        Ok(bytes.len())
    }

    fn sync(&self) -> io::Result<()> {
        self.flush()
    }
}
