// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

//! Process-global logger exports transcreated from `global.go` and the global
//! portion of `log.go`.
//!
//! The logging calls are cold: a statement that logs nothing keeps the code
//! that builds their fields out of its hot path.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use tidb_goruntime::sync::RwLock;

use crate::{init_logger, AtomicLevel, Config, Field, Level, Logger, SugaredLogger};

static GLOBAL_LOGGER_GEN: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static TLS_GLOBAL_LEVEL: std::cell::RefCell<(u64, Option<AtomicLevel>)> =
        const { std::cell::RefCell::new((0, None)) };
}

fn globals() -> &'static RwLock<Logger> {
    static GLOBALS: OnceLock<RwLock<Logger>> = OnceLock::new();
    GLOBALS.get_or_init(|| {
        let config = Config {
            level: "info".to_owned(),
            ..Config::default()
        };
        let (logger, _) = init_logger(&config).expect("default logger config must be valid");
        RwLock::new(logger)
    })
}

/// Returns the current global logger.
pub fn l() -> Logger {
    globals()
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

/// Returns the current global sugared logger.
pub fn s() -> SugaredLogger {
    l().sugar()
}

/// A one-shot restoration handle returned by [`replace_globals`].
#[derive(Debug)]
pub struct GlobalRestore(Option<Logger>);

impl GlobalRestore {
    /// Restores the logger active before replacement.
    pub fn restore(mut self) {
        if let Some(previous) = self.0.take() {
            *globals().write().unwrap_or_else(|error| error.into_inner()) = previous;
            GLOBAL_LOGGER_GEN.fetch_add(1, Ordering::Release);
        }
    }
}

/// Replaces the process-global logger and returns a restoration handle.
pub fn replace_globals(logger: Logger) -> GlobalRestore {
    let mut global = globals().write().unwrap_or_else(|error| error.into_inner());
    let previous = std::mem::replace(&mut *global, logger);
    GLOBAL_LOGGER_GEN.fetch_add(1, Ordering::Release);
    GlobalRestore(Some(previous))
}

/// Flushes the global logger.
pub fn sync() -> std::io::Result<()> {
    l().sync()?;
    s().sync()
}

/// Changes the global logging level.
pub fn set_level(level: Level) {
    l().level_controller().set(level);
}

/// Returns the global logging level.
pub fn get_level() -> Level {
    let gen = GLOBAL_LOGGER_GEN.load(Ordering::Acquire);
    TLS_GLOBAL_LEVEL.with(|cell| {
        if let Ok(borrow) = cell.try_borrow() {
            if borrow.0 == gen {
                if let Some(level) = &borrow.1 {
                    return level.get();
                }
            }
        }
        let (fresh_gen, level) = {
            let guard = globals().read().unwrap_or_else(|error| error.into_inner());
            (GLOBAL_LOGGER_GEN.load(Ordering::Acquire), guard.level_controller())
        };
        let current = level.get();
        if let Ok(mut borrow) = cell.try_borrow_mut() {
            *borrow = (fresh_gen, Some(level));
        }
        current
    })
}

/// Returns a child of the global logger with structured fields.
pub fn with(fields: &[Field]) -> Logger {
    l().with_fields(fields)
}

/// Logs at debug level through the global logger.
#[cold]
#[track_caller]
pub fn debug(message: &str, fields: &[Field]) {
    l().debug(message, fields);
}

/// Logs at info level through the global logger.
#[cold]
#[track_caller]
pub fn info(message: &str, fields: &[Field]) {
    l().info(message, fields);
}

/// Logs at warn level through the global logger.
#[cold]
#[track_caller]
pub fn warn(message: &str, fields: &[Field]) {
    l().warn(message, fields);
}

/// Logs at error level through the global logger.
#[cold]
#[track_caller]
pub fn error(message: &str, fields: &[Field]) {
    l().error(message, fields);
}

/// Logs and panics through the global logger.
#[cold]
#[track_caller]
pub fn panic(message: &str, fields: &[Field]) -> ! {
    l().panic(message, fields)
}

/// Logs and exits through the global logger.
#[track_caller]
pub fn fatal(message: &str, fields: &[Field]) -> ! {
    l().fatal(message, fields)
}
