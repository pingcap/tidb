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

//! The process's table of open files, grown before the process has threads.
//!
//! Linux doubles the table when a descriptor does not fit (64, 128, 256,
//! ...). Growing the table of a process with threads waits for an RCU grace
//! period, tens of milliseconds on a busy machine, and every other thread
//! that opens a file or a socket meanwhile waits with it (`expand_files`).
//! 256 clients connecting at once to a new server hit that as its workers
//! dialed TiKV: all of their first transactions stood still for 40 ms. A
//! process with one thread grows its table without waiting, and the table
//! never shrinks.

/// Descriptors the table holds from the start: 8 bytes of kernel memory each.
const DESCRIPTORS: libc::rlim_t = 65_536;

/// Grows the table to [`DESCRIPTORS`], or to the process's limit if that is
/// lower. Call it first in `main`, while the process has one thread.
///
/// # Errors
///
/// The reason the table stays as it was; it then grows as descriptors are
/// opened.
pub fn grow() -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: writes the limit into the struct it is given.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let last = libc::c_int::try_from(limit.rlim_cur.min(DESCRIPTORS).saturating_sub(1)).unwrap_or(libc::c_int::MAX);
    let file = std::fs::File::open("/dev/null")?;
    // SAFETY: duplicates a descriptor this function owns onto the first free
    // one from `last` on, and closes the duplicate, which nothing else saw.
    unsafe {
        let high = libc::fcntl(file.as_raw_fd(), libc::F_DUPFD_CLOEXEC, last);
        if high < 0 {
            return Err(std::io::Error::last_os_error());
        }
        libc::close(high);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_table_holds_a_busy_servers_descriptors_from_the_start() {
        super::grow().unwrap();
        #[cfg(target_os = "linux")]
        {
            let read = |path: &str| std::fs::read_to_string(path).unwrap();
            let status = read("/proc/self/status");
            let size: u64 = status.lines().find_map(|line| line.strip_prefix("FDSize:")).unwrap().trim().parse().unwrap();
            let limits = read("/proc/self/limits");
            let soft = limits.lines().find_map(|line| line.strip_prefix("Max open files")).unwrap();
            let soft = soft.split_whitespace().next().unwrap().parse().unwrap_or(u64::MAX);
            assert!(size >= soft.min(super::DESCRIPTORS), "the table holds {size} descriptors of {soft}");
        }
    }
}
