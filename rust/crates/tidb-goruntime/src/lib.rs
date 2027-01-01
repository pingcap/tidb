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
// See the License for the specific language governing permissions and
// limitations under the License.


//! The Go runtime and standard-library semantics the port reproduces exactly
//! wherever TiDB's Go code relies on them: shared slices and their growth
//! (`go_runtime`), Go strings as byte sequences (`go_string`) and `strconv`'s
//! number formatting (`tidb-go-strconv`).

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub use gostd::base64 as go_base64;
pub mod go_bytes;
pub mod go_cmp;
pub mod go_crc64;
pub mod go_duration;
pub use gostd::filepath as go_filepath;
pub mod go_heap;
pub mod go_hex;
pub mod go_json;
pub mod go_json_scanner;
pub mod go_os;
pub mod go_pdqsort;
pub mod worker_pool;
pub mod wait_group;
pub mod goroutine;
// Asks the kernel for a larger descriptor table.
#[allow(unsafe_code)]
pub mod fd_table;
// Maps memory and moves the program's code mapping.
#[allow(unsafe_code)]
pub mod huge_text;
#[allow(unsafe_code)]
pub mod proc;
pub mod sync;
#[cfg(any(test, feature = "testify"))]
pub mod testify;
pub mod deferred_drop;
mod defer;
mod block_profile;
mod cgroup;
mod sched_latency;
#[allow(unsafe_code)]
mod golock;
pub use defer::defer;
#[cfg(feature = "lock-count")]
pub use golock::count as lock_count;
#[allow(unsafe_code)]
pub mod chan;
pub mod go;
pub mod notify;
pub mod recovered;
pub mod thread;
pub use gostd::time;
pub mod go_runtime;
pub mod go_syscall;
pub mod go_unicode;
mod go_string;
#[cfg(test)]
mod bench_vs_go;

pub use gostd::json::{append_go_json_string, go_json_literal};
pub use go_string::{sprint_slice, decode_go_utf8_lossy, go_chars, go_utf8_text, GoChars, GoString, GoStringSource};
