//! Go `pkg/executor/importer`.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod import_into_options;

use tidb_driver_error::DriverError;
mod import;
pub use import::*;

pub mod chunk_process;
#[cfg(test)]
mod chunk_process_tests;
#[cfg(test)]
mod conflict_records_tests;
pub mod engine_process;
mod file_match;
pub mod job;
pub mod kv_encode;
mod local;
#[cfg(test)]
mod plan_tests;
pub mod precheck;
pub mod query_import;
pub mod query_source;
pub mod sampler;
#[cfg(test)]
mod sampler_tests;
pub mod table_import;
#[cfg(test)]
mod table_import_tests;

// Go's test binary links `planner/core`, whose `init` sets `expression.BuildSimpleExpr`.
#[cfg(test)]
tidb_planner_init::link!();
