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

//! The program's code on huge pages (Linux).
//!
//! The server's code is a few hundred megabytes, and one statement runs
//! through a couple of thousand functions spread over it. On 4 KiB pages
//! that is far more pages than an instruction TLB holds (a few hundred
//! entries), so the processor keeps walking page tables, and inside a
//! virtual machine each walk is a nested one. On 2 MiB pages the whole
//! program is about a hundred entries.
//!
//! The kernel backs file mappings with huge pages only when built for it
//! (`CONFIG_READ_ONLY_THP_FOR_FS`, usually off), so the code is copied into
//! anonymous memory that asks for huge pages and moved over the original
//! mapping, as Chromium and HHVM do. Addresses and bytes are unchanged.
//! The copy stays resident (the size of the code); `perf` cannot name
//! symbols in it, so `TIDB_HUGE_TEXT=0` turns it off for a profiling run.
//!
//! The heap asks for huge pages too (`tidb-jemalloc`'s options), and those a
//! server without clients does not need: one small object keeps its whole
//! 2 MiB page resident, which made 61 MB of heap 169 MB on an idle server.
//! [`hold_huge_heap`] keeps the heap on small pages from the start, and
//! [`allow_huge_heap`] gives it huge ones when the first client logs in.

/// The largest executable mapping of `exe` in `/proc/self/maps` text, as
/// `(start, end)`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn executable_text(maps: &str, exe: &str) -> Option<(usize, usize)> {
    maps.lines()
        .filter_map(|line| {
            // `start-end perms offset dev inode path`
            let mut fields = line.split_whitespace();
            let (range, perms) = (fields.next()?, fields.next()?);
            let path = fields.nth(3)?;
            if perms != "r-xp" || path != exe {
                return None;
            }
            let (start, end) = range.split_once('-')?;
            Some((usize::from_str_radix(start, 16).ok()?, usize::from_str_radix(end, 16).ok()?))
        })
        .max_by_key(|(start, end)| end - start)
}

/// The huge-page-aligned interior of `start..end`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn aligned_interior(start: usize, end: usize, huge: usize) -> Option<(usize, usize)> {
    let first = start.checked_next_multiple_of(huge)?;
    let last = end / huge * huge;
    (last > first).then_some((first, last))
}

/// Moves the program's code onto transparent huge pages; returns the bytes
/// moved (0 where there is nothing to do: not Linux, huge pages off,
/// `TIDB_HUGE_TEXT=0`). Call it first in `main`, while the process has one
/// thread: another thread running the code as its mapping is replaced
/// would fault.
///
/// # Errors
///
/// The reason nothing was moved; the program runs on as it was.
pub fn back_text_with_huge_pages() -> Result<usize, String> {
    #[cfg(target_os = "linux")]
    {
        linux::back_text_with_huge_pages()
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(0)
    }
}

/// Whether [`hold_huge_heap`] still holds huge pages back.
static HEAP_HELD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// New memory of the process takes small pages until [`allow_huge_heap`]
/// (Linux). Call it after [`back_text_with_huge_pages`], whose pages stay as
/// they are. A process started with huge pages disabled is left alone.
pub fn hold_huge_heap() {
    #[cfg(target_os = "linux")]
    if linux::huge_pages_disabled() == Some(false) && linux::disable_huge_pages(true) {
        HEAP_HELD.store(true, std::sync::atomic::Ordering::Release);
    }
}

/// New memory takes huge pages where the heap asks for them, from the first
/// call on.
pub fn allow_huge_heap() {
    use std::sync::atomic::Ordering;
    if HEAP_HELD.load(Ordering::Relaxed) && HEAP_HELD.swap(false, Ordering::AcqRel) {
        #[cfg(target_os = "linux")]
        linux::disable_huge_pages(false);
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use super::{aligned_interior, executable_text};

    const UNUSED: libc::c_ulong = 0;

    /// Whether the process has huge pages disabled (`None`: the kernel does
    /// not say).
    pub(super) fn huge_pages_disabled() -> Option<bool> {
        // SAFETY: reads a flag of this process.
        match unsafe { libc::prctl(libc::PR_GET_THP_DISABLE, UNUSED, UNUSED, UNUSED, UNUSED) } {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }

    /// Sets that flag; whether the kernel took it.
    pub(super) fn disable_huge_pages(disable: bool) -> bool {
        // SAFETY: a flag of this process that decides only which page size
        // backs memory touched later.
        unsafe { libc::prctl(libc::PR_SET_THP_DISABLE, libc::c_ulong::from(disable), UNUSED, UNUSED, UNUSED) == 0 }
    }

    fn read(path: &str) -> Result<String, String> {
        std::fs::read_to_string(path).map_err(|error| format!("{path}: {error}"))
    }

    pub(super) fn back_text_with_huge_pages() -> Result<usize, String> {
        if std::env::var_os("TIDB_HUGE_TEXT").is_some_and(|value| value == "0") {
            return Ok(0);
        }
        let Ok(mode) = read("/sys/kernel/mm/transparent_hugepage/enabled") else {
            return Ok(0);
        };
        if mode.contains("[never]") {
            return Ok(0);
        }
        let huge = read("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size")?
            .trim()
            .parse::<usize>()
            .map_err(|error| format!("hpage_pmd_size: {error}"))?;
        let threads = std::fs::read_dir("/proc/self/task").map_err(|error| error.to_string())?.count();
        if threads != 1 {
            return Err(format!("{threads} threads already run"));
        }
        let exe = std::fs::read_link("/proc/self/exe").map_err(|error| error.to_string())?;
        let (start, end) = executable_text(&read("/proc/self/maps")?, &exe.to_string_lossy())
            .ok_or("no executable mapping of the program")?;
        let Some((first, last)) = aligned_interior(start, end, huge) else {
            return Ok(0);
        };
        let len = last - first;
        let failed = |what: &str| format!("{what}: {}", std::io::Error::last_os_error());
        // SAFETY: the scratch mapping is this function's own until it is
        // moved; the code range is mapped and readable; the process has one
        // thread, and `mremap` replaces the range's mapping atomically with
        // pages holding the same bytes, so the instruction it returns to is
        // unchanged.
        unsafe {
            // An aligned scratch range, so its faults can take huge pages.
            let raw = libc::mmap(
                std::ptr::null_mut(),
                len + huge,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            );
            if raw == libc::MAP_FAILED {
                return Err(failed("mmap"));
            }
            let raw = raw as usize;
            let scratch = raw.next_multiple_of(huge);
            if scratch > raw {
                libc::munmap(raw as *mut libc::c_void, scratch - raw);
            }
            let tail = raw + len + huge - (scratch + len);
            if tail > 0 {
                libc::munmap((scratch + len) as *mut libc::c_void, tail);
            }
            let scratch = scratch as *mut libc::c_void;
            let release = |error: String| {
                libc::munmap(scratch, len);
                Err(error)
            };
            if libc::madvise(scratch, len, libc::MADV_HUGEPAGE) != 0 {
                return release(failed("madvise"));
            }
            std::ptr::copy_nonoverlapping(first as *const u8, scratch.cast::<u8>(), len);
            if libc::mprotect(scratch, len, libc::PROT_READ | libc::PROT_EXEC) != 0 {
                return release(failed("mprotect"));
            }
            let moved = libc::mremap(
                scratch,
                len,
                len,
                libc::MREMAP_MAYMOVE | libc::MREMAP_FIXED,
                first as *mut libc::c_void,
            );
            if moved == libc::MAP_FAILED {
                return release(failed("mremap"));
            }
        }
        Ok(len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn the_heap_waits_for_the_first_client_to_take_huge_pages() {
        assert_eq!(linux::huge_pages_disabled(), Some(false));
        hold_huge_heap();
        assert_eq!(linux::huge_pages_disabled(), Some(true));
        allow_huge_heap();
        assert_eq!(linux::huge_pages_disabled(), Some(false));
        // A process that has them disabled for its own reasons stays so.
        assert!(linux::disable_huge_pages(true));
        hold_huge_heap();
        allow_huge_heap();
        assert_eq!(linux::huge_pages_disabled(), Some(true));
        assert!(linux::disable_huge_pages(false));
    }

    #[test]
    fn the_code_range_and_its_huge_page_interior() {
        let maps = "\
55d0c0000000-55d0c3a00000 r--p 00000000 08:10 131 /usr/bin/tidb-server
55d0c3a00000-55d0d1e6f000 r-xp 03a00000 08:10 131 /usr/bin/tidb-server
55d0d1e6f000-55d0d2f00000 rw-p 1226f000 08:10 131 /usr/bin/tidb-server
7f1c00000000-7f1c00200000 r-xp 00000000 08:10 77 /usr/lib64/libc.so.6
7f1c10000000-7f1c10001000 r-xp 00000000 00:00 0 [vdso]
";
        let text = executable_text(maps, "/usr/bin/tidb-server");
        assert_eq!(text, Some((0x55d0_c3a0_0000, 0x55d0_d1e6_f000)));
        assert_eq!(executable_text(maps, "/usr/bin/other"), None);
        let huge = 2 << 20;
        assert_eq!(aligned_interior(0x55d0_c3a0_0000, 0x55d0_d1e6_f000, huge), Some((0x55d0_c3a0_0000, 0x55d0_d1e0_0000)));
        assert_eq!(aligned_interior(0x1000, 0x2f_f000, huge), None);
        assert_eq!(aligned_interior(0x1000, 0x40_1000, huge), Some((0x20_0000, 0x40_0000)));
    }
}
