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

//! The global allocator of every TiDB Rust binary and test binary: jemalloc,
//! as production TiKV ships. Go's runtime owns its allocator; the statement
//! path here is allocation-heavy, and the system allocator was about twice
//! as slow on it (a 50k-row INSERT ... SELECT: 915 ms on macOS malloc, 510 ms
//! on jemalloc, 480 ms in Go master's testkit).
//!
//! A `#[global_allocator]` reaches only the binaries that link its crate, so
//! each binary and test target names this one: `use tidb_jemalloc as _;`
//! (library roots under `#[cfg(test)]`).

#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// A nextest test process closes the pipe descriptors it inherited before
/// `main`. nextest spawns tests from several threads, and on macOS std
/// makes a child's stdout/stderr pipe with `pipe()` and sets `FD_CLOEXEC`
/// afterwards (no `pipe2`), so a test spawned in between inherits another
/// test's pipe ends; it holds them while it runs, nextest never sees EOF on
/// the other test's output after that test exits, and reports it LEAK. A
/// test process starts with nothing but stdin, stdout and stderr, so every
/// other pipe it holds at start is such a stray. Only under nextest
/// (`NEXTEST_RUN_ID`): a production binary keeps what it inherits.
#[cfg(unix)]
#[allow(unsafe_code)]
mod close_inherited_pipes {
    extern "C" fn close_inherited_pipes() {
        if std::env::var_os("NEXTEST_RUN_ID").is_none() {
            return;
        }
        // SAFETY: no preconditions.
        let limit = unsafe { libc::getdtablesize() }.clamp(3, 4096);
        for fd in 3..limit {
            // SAFETY: a zeroed stat is a valid output buffer; an unused
            // descriptor fails with EBADF.
            let mut stat: libc::stat = unsafe { std::mem::zeroed() };
            if unsafe { libc::fstat(fd, &mut stat) } == 0 && (stat.st_mode & libc::S_IFMT) == libc::S_IFIFO {
                // SAFETY: the process owns its descriptors and nothing has
                // used this one: `main` has not started.
                unsafe { libc::close(fd) };
            }
        }
    }

    #[used]
    #[cfg_attr(target_os = "macos", link_section = "__DATA,__mod_init_func")]
    #[cfg_attr(not(target_os = "macos"), link_section = ".init_array")]
    static CLOSE_INHERITED_PIPES: extern "C" fn() = close_inherited_pipes;
}
