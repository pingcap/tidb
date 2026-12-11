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

//! Go `pkg/ingestor/globalsort/orphandata`: measures, and deletes a bounded
//! batch of, the global-sort objects in cloud storage that no DXF task owns.

#[cfg(test)]
use tidb_jemalloc as _;

use std::sync::Arc;

use tidb_gocontext::Context;
use tidb_log::{Field, Logger, Value};
use tidb_objstore::storeapi::Storage;

/// Go `ActiveProducerChecker`: whether any task that can create or own
/// global-sort objects is still running. While it reports true, objects in
/// cloud storage may still be in use or pending cleanup, so they cannot be
/// treated as orphan data.
pub trait ActiveProducerChecker: Send + Sync {
    /// Go `HasActiveProducers`.
    ///
    /// # Errors
    /// The check failed.
    fn has_active_producers(&self, ctx: &Context) -> Result<bool, String>;
}

/// Go `Config`.
#[derive(Default)]
pub struct Config {
    /// Go `ActiveProducerChecker`.
    pub active_producer_checker: Option<Arc<dyn ActiveProducerChecker>>,
    /// Go `GetStorageURI`: the cloud storage URI to scan, called on every
    /// run so it reads the latest value of the system variable.
    pub get_storage_uri: Option<Box<dyn Fn() -> String + Send + Sync>>,
    /// Go `Logger` (`zap.NewNop()` when `None`).
    pub logger: Option<Logger>,
    /// Go `RetainedPrefixes`: object-store namespaces other DXF components
    /// keep after a task finishes; their objects are not orphan data.
    pub retained_prefixes: Vec<String>,
}

/// Go `missingActiveProducerChecker`.
struct MissingActiveProducerChecker;

impl ActiveProducerChecker for MissingActiveProducerChecker {
    fn has_active_producers(&self, _: &Context) -> Result<bool, String> {
        Ok(true)
    }
}

/// Go `storeFactory`.
pub type StoreFactory =
    Box<dyn Fn(&Context, &str) -> Result<Arc<dyn Storage>, String> + Send + Sync>;

/// Go `Cleaner`: measures and deletes orphan global-sort objects when no
/// producer is active. Its gauge records the size observed before cleanup.
pub struct Cleaner {
    active_producer_checker: Arc<dyn ActiveProducerChecker>,
    get_storage_uri: Box<dyn Fn() -> String + Send + Sync>,
    logger: Option<Logger>,
    retained_prefixes: Vec<String>,
    /// Go `storeFactory`: builds the object store for a scan; tests
    /// substitute it.
    store_factory: StoreFactory,
}

impl Cleaner {
    /// Go `NewCleaner`.
    #[must_use]
    pub fn new(cfg: Config) -> Self {
        Self {
            active_producer_checker: cfg
                .active_producer_checker
                .unwrap_or_else(|| Arc::new(MissingActiveProducerChecker)),
            get_storage_uri: cfg.get_storage_uri.unwrap_or_else(|| Box::new(String::new)),
            logger: cfg.logger,
            retained_prefixes: cfg.retained_prefixes,
            store_factory: Box::new(new_store),
        }
    }

    /// Go's test substitution of `storeFactory`.
    #[must_use]
    pub fn with_store_factory(mut self, store_factory: StoreFactory) -> Self {
        self.store_factory = store_factory;
        self
    }

    fn warn(&self, ctx: &Context, message: &str, fields: &[Field]) {
        if ctx.err().is_none() {
            if let Some(logger) = &self.logger {
                logger.warn(message, fields);
            }
        }
    }

    /// Go `Trigger`: measures orphan global-sort objects and deletes a
    /// bounded batch of scanned keys after confirming that no producer is
    /// active. It runs synchronously and is not safe for concurrent use; the
    /// owner daemon calls it serially from its own thread, which also owns
    /// cancellation.
    pub fn trigger(&self, ctx: &Context) {
        let storage_uri = (self.get_storage_uri)();
        if storage_uri.is_empty() {
            return;
        }

        match self.active_producer_checker.has_active_producers(ctx) {
            Err(err) => {
                self.warn(
                    ctx,
                    "global sort orphan data cleaner failed to check active producers",
                    &[error_field(err)],
                );
                return;
            }
            Ok(true) => return,
            Ok(false) => {}
        }

        let storage = match (self.store_factory)(ctx, &storage_uri) {
            Ok(storage) => storage,
            Err(err) => {
                self.warn(
                    ctx,
                    "global sort orphan data cleaner failed to create storage",
                    &[error_field(err)],
                );
                return;
            }
        };
        let _close = CloseOnDrop(Arc::clone(&storage));

        let stats = match scan_orphan_data(ctx, storage.as_ref(), &self.retained_prefixes) {
            Ok(stats) => stats,
            Err(err) => {
                self.warn(
                    ctx,
                    "global sort orphan data cleaner failed to scan storage",
                    &[error_field(err)],
                );
                return;
            }
        };

        // Re-check after the scan, then delete only the exact captured keys:
        // never expand a scanned namespace with another listing. Normal task
        // IDs are not reused, so a new task cannot own these keys. A task's
        // row remains until its normal cleanup finishes, making a task that
        // starts and finishes between the two checks harmless. Late writers
        // can recreate orphan keys; a future sweep will find them.
        match self.active_producer_checker.has_active_producers(ctx) {
            Err(err) => {
                self.warn(
                    ctx,
                    "global sort orphan data cleaner failed to check active producers",
                    &[error_field(err)],
                );
                return;
            }
            Ok(true) => {
                if let Some(logger) = &self.logger {
                    logger.info(
                        "global sort orphan data cleaner discarded scan because tasks appeared",
                        &[],
                    );
                }
                return;
            }
            Ok(false) => {}
        }

        // Publish the complete observation before cleanup, even if deletion
        // fails or the batch limit leaves some objects for a future sweep.
        tidb_metrics::globalsort::GLOBAL_SORT_ORPHAN_DATA_SIZE
            .with_label_values::<&str>(&[])
            .set(stats.size_bytes as f64);
        if !stats.deletion_candidates.is_empty()
            && storage
                .delete_files(ctx, &stats.deletion_candidates)
                .is_err()
        {
            // Storage errors can embed credentials from the supplied URI.
            self.warn(
                ctx,
                "global sort orphan data cleaner failed to delete objects",
                &[int_field(
                    "deletion-candidate-count",
                    stats.deletion_candidates.len() as i64,
                )],
            );
        }
        if let Some(logger) = &self.logger {
            logger.info(
                "global sort orphan data cleaner finished",
                &[
                    int_field("size-bytes", stats.size_bytes),
                    int_field("object-count", stats.object_count),
                    int_field(
                        "deletion-candidate-count",
                        stats.deletion_candidates.len() as i64,
                    ),
                    Field::new(
                        "sample-objects",
                        Value::Array(
                            stats
                                .sample_objects
                                .iter()
                                .map(|object| Value::Str(object.clone()))
                                .collect(),
                        ),
                    ),
                    Field::new("sample-truncated", Value::Bool(stats.truncated)),
                ],
            );
        }
    }

    /// Go `Reset`: removes the published orphan data size. The scheduler
    /// calls it on owner change, so a former owner stops exporting the last
    /// value it observed. The series is deleted rather than set to zero, so
    /// a measured zero stays distinguishable from "not measured".
    pub fn reset(&self) {
        tidb_metrics::globalsort::GLOBAL_SORT_ORPHAN_DATA_SIZE.reset();
    }
}

/// Go `defer storage.Close()`.
struct CloseOnDrop(Arc<dyn Storage>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        self.0.close();
    }
}

fn error_field(err: impl std::fmt::Display) -> Field {
    Field::new("error", Value::Str(err.to_string()))
}

fn int_field(name: &str, value: i64) -> Field {
    Field::new(name, Value::I64(value))
}

/// Go `newStore`.
fn new_store(ctx: &Context, uri: &str) -> Result<Arc<dyn Storage>, String> {
    let backend = tidb_objstore::parse_backend(uri, None)?;
    tidb_objstore::new_with_default_opt(ctx, &backend).map_err(|err| err.to_string())
}

/// Go `sampleObjectLimit`: how many object names are kept for diagnostics.
const SAMPLE_OBJECT_LIMIT: usize = 10;
/// Go `cleanupObjectLimit`: each sweep deletes at most one object-store
/// deletion batch.
const CLEANUP_OBJECT_LIMIT: usize = 1000;

/// Go `isRetainedObjectPath`.
fn is_retained_object_path(path: &str, retained_prefixes: &[String]) -> bool {
    retained_prefixes
        .iter()
        .any(|prefix| path.starts_with(prefix.as_str()))
}

/// Go `scanStats`: the global-sort orphan objects a scan found.
#[derive(Debug, Default, PartialEq, Eq)]
struct ScanStats {
    size_bytes: i64,
    object_count: i64,
    sample_objects: Vec<String>,
    truncated: bool,
    deletion_candidates: Vec<String>,
}

/// Go `scanOrphanData`: walks all storage to measure orphan objects and
/// captures a bounded set of exact keys for deletion, skipping
/// `retained_prefixes`.
fn scan_orphan_data(
    ctx: &Context,
    storage: &dyn Storage,
    retained_prefixes: &[String],
) -> Result<ScanStats, String> {
    let mut stats = ScanStats::default();
    storage
        .walk_dir(
            ctx,
            Some(&tidb_objstore::storeapi::WalkOption::default()),
            &mut |path, size| {
                if is_retained_object_path(path, retained_prefixes) {
                    return Ok(());
                }
                stats.object_count += 1;
                if stats.deletion_candidates.len() < CLEANUP_OBJECT_LIMIT {
                    stats.deletion_candidates.push(path.to_owned());
                }
                if stats.sample_objects.len() < SAMPLE_OBJECT_LIMIT {
                    stats.sample_objects.push(path.to_owned());
                } else {
                    stats.truncated = true;
                }
                if size >= 0 {
                    stats.size_bytes += size;
                }
                Ok(())
            },
        )
        .map_err(|err| format!("scan global sort orphan objects: {err}"))?;
    Ok(stats)
}

#[cfg(test)]
mod tests;
