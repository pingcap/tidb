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

#[cfg(not(feature = "count-allocations"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(feature = "count-allocations")]
#[global_allocator]
static GLOBAL_ALLOCATOR: counting::Counting = counting::Counting;

/// jemalloc's options (jemalloc reads `malloc_conf`; the
/// `_RJEM_MALLOC_CONF` environment variable still overrides them): heap and
/// allocator metadata on transparent huge pages, which a `madvise`-mode
/// kernel gives only to ranges that ask. A statement touches state spread
/// over the heaps of hundreds of sessions; on the testbed pod (THP
/// `madvise`, 14 CPUs, sysbench at 256 threads) one server binary did
/// read-only 4,469 -> 4,579 TPS and write-only 9,375 -> 9,990 TPS with it.
/// Per-CPU arenas on top gave read-only 4,686 but write-only only 9,629, so
/// they stay off. Larger thread caches (up to 1000 small and 100 large
/// objects a bin, twice the default fill), as statements free on other
/// threads than they allocated on: alternating runs against the default
/// sizes measured them neutral (write-only 9,605 against 9,706 and 9,526,
/// read-only 4,828 and 4,689 against 4,712 and 4,683). A background purging
/// thread (with or without longer decay) cost both (write-only 9,308 and
/// 9,182 against 9,760), so purging stays inline.
///
/// `prof:true` sets the heap profiler up and `prof_active:false` keeps it from
/// sampling until a dump asks for it (`tidb_allocator_stats::dump`): a sampled
/// allocation pays a DWARF unwind, up to 9% of the CPU of an index lookup,
/// where Go's `MemProfileRate` walks frame pointers. `lg_prof_sample:19` is
/// Go's rate, 512 KiB.
///
/// `oversize_threshold:0` keeps freed allocations above 8 MiB for reuse until
/// the ordinary decay, as Go's page heap does. By default jemalloc returns them
/// to the system at once, and every large coprocessor response faulted its
/// pages in again (TPC-H Q9: 600k faults, 0.7 s of CPU).
#[allow(unsafe_code)]
mod malloc_conf {
    macro_rules! options {
        ($system:literal) => {
            concat!("prof:true,prof_active:false,lg_prof_sample:19,oversize_threshold:0", $system, "\0")
        };
    }
    #[cfg(target_os = "linux")]
    const OPTIONS: &str =
        options!(",thp:always,metadata_thp:always,tcache_nslots_small_max:1000,lg_tcache_nslots_mul:2,tcache_nslots_large:100");
    #[cfg(not(target_os = "linux"))]
    const OPTIONS: &str = options!("");

    /// A C `const char *`, as jemalloc declares it.
    #[used]
    #[unsafe(export_name = "_rjem_malloc_conf")]
    static MALLOC_CONF: Option<&std::ffi::c_char> =
        // SAFETY: OPTIONS is a nonempty, static NUL-terminated string.
        Some(unsafe { &*OPTIONS.as_ptr().cast() });
}

/// The comparison behind every `==` of strings and slices. An empty one points
/// at address 1, and glibc's AVX-512 `memcmp` loads from its arguments even at
/// length 0, masked: on a Xeon 8573C the suppressed fault cost 89-114 ns, where
/// a comparison of 30 bytes takes 2.3 ns.
#[allow(unsafe_code)]
mod empty_compare {
    use std::ffi::{c_int, c_void};

    /// # Safety
    ///
    /// C's `bcmp`: `a` and `b` are readable for `len` bytes.
    // Not inlined: LLVM turns the `memcmp` of an inlined copy into `bcmp` again.
    #[inline(never)]
    #[unsafe(no_mangle)]
    unsafe extern "C" fn bcmp(a: *const c_void, b: *const c_void, len: usize) -> c_int {
        if len == 0 {
            return 0;
        }
        // SAFETY: the caller's contract.
        unsafe { libc::memcmp(a, b, len) }
    }
}

#[cfg(feature = "count-allocations")]
pub use counting::{
    exchange_thread_counts, process_instructions, thread_allocated_bytes, thread_allocations, trace_sites,
};

/// Test builds only: jemalloc behind a per-thread allocation counter, read by
/// the allocation-budget tests ([`thread_allocations`]).
#[cfg(feature = "count-allocations")]
#[allow(unsafe_code)]
mod counting {
    use std::alloc::{GlobalAlloc, Layout};
    use std::cell::Cell;

    thread_local! {
        static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
        static ALLOCATED_BYTES: Cell<u64> = const { Cell::new(0) };
    }

    /// The allocations (and reallocations) this thread has made so far.
    #[must_use]
    pub fn thread_allocations() -> u64 {
        ALLOCATIONS.with(Cell::get)
    }

    /// The bytes those allocations requested (a reallocation counts its new
    /// size). Copies into memory already allocated are not counted.
    #[must_use]
    pub fn thread_allocated_bytes() -> u64 {
        ALLOCATED_BYTES.with(Cell::get)
    }

    /// Replaces this thread's counts (allocations, bytes) with `counts` and
    /// returns the ones it held: a goroutine runtime swaps a goroutine's own
    /// counts in while it runs, so the counts follow the goroutine and not
    /// the worker thread other goroutines share.
    pub fn exchange_thread_counts(counts: (u64, u64)) -> (u64, u64) {
        (
            ALLOCATIONS.with(|count| count.replace(counts.0)),
            ALLOCATED_BYTES.with(|total| total.replace(counts.1)),
        )
    }

    /// The instructions this process has run so far, user and kernel, or 0
    /// where the kernel does not say (it does on macOS): unlike time, a
    /// benchmark's instructions repeat on a busy machine.
    #[must_use]
    pub fn process_instructions() -> u64 {
        #[cfg(target_os = "macos")]
        {
            let mut usage = std::mem::MaybeUninit::<libc::rusage_info_v4>::zeroed();
            // SAFETY: `usage` is a zeroed `rusage_info_v4`, the struct
            // `RUSAGE_INFO_V4` asks the kernel to fill, valid when all zero.
            unsafe {
                libc::proc_pid_rusage(libc::getpid(), libc::RUSAGE_INFO_V4, usage.as_mut_ptr().cast());
                usage.assume_init().ri_instructions
            }
        }
        #[cfg(not(target_os = "macos"))]
        0
    }

    thread_local! {
        static TRACING: Cell<bool> = const { Cell::new(false) };
        static IN_TRACE: Cell<bool> = const { Cell::new(false) };
        static TRACES: std::cell::RefCell<Vec<(usize, std::backtrace::Backtrace)>> =
            const { std::cell::RefCell::new(Vec::new()) };
    }

    /// Runs `f`, capturing the size and backtrace of each allocation this
    /// thread makes meanwhile (the allocations the capture itself makes are not traced).
    pub fn trace_sites(f: impl FnOnce()) -> Vec<(usize, std::backtrace::Backtrace)> {
        TRACING.with(|t| t.set(true));
        f();
        TRACING.with(|t| t.set(false));
        TRACES.with(|t| std::mem::take(&mut *t.borrow_mut()))
    }

    fn trace(bytes: usize) {
        if TRACING.try_with(Cell::get).unwrap_or(false) && !IN_TRACE.try_with(Cell::get).unwrap_or(true) {
            IN_TRACE.with(|t| t.set(true));
            let bt = std::backtrace::Backtrace::force_capture();
            let _ = TRACES.try_with(|t| t.borrow_mut().push((bytes, bt)));
            IN_TRACE.with(|t| t.set(false));
        }
    }

    fn count(bytes: usize) {
        trace(bytes);
        // `try_with`: a thread's last frees and allocations can run after
        // its locals are gone.
        let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
        let _ = ALLOCATED_BYTES.try_with(|total| total.set(total.get() + bytes as u64));
    }

    pub struct Counting;

    // SAFETY: every method forwards to jemalloc with the caller's arguments;
    // the counter touches no allocator state.
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            count(layout.size());
            unsafe { tikv_jemallocator::Jemalloc.alloc(layout) }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            count(layout.size());
            unsafe { tikv_jemallocator::Jemalloc.alloc_zeroed(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { tikv_jemallocator::Jemalloc.dealloc(ptr, layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            count(new_size);
            unsafe { tikv_jemallocator::Jemalloc.realloc(ptr, layout, new_size) }
        }
    }
}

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
