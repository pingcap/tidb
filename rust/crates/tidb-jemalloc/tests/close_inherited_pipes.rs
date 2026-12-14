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

//! A nextest test process drops the pipes it inherited from a sibling's
//! spawn (the LEAK reports): `tidb_jemalloc` closes them before `main`.
#![allow(unsafe_code)]

use tidb_jemalloc as _;

const PROBE: &str = "TIDB_JEMALLOC_INHERITED_FD";

/// The child half: the inherited descriptor is gone by the time a test runs.
#[test]
fn inherited_descriptor_is_closed_in_the_child() {
    let Some(fd) = std::env::var(PROBE).ok().and_then(|fd| fd.parse::<i32>().ok()) else {
        return;
    };
    // SAFETY: F_GETFD only reads the descriptor's flags.
    assert_eq!(unsafe { libc::fcntl(fd, libc::F_GETFD) }, -1, "fd {fd} survived to the test");
}

/// A test process spawned with another process's pipe end (no
/// `FD_CLOEXEC`, as a racing sibling spawn leaves it) closes it at start.
#[test]
fn a_test_process_closes_a_pipe_it_inherited() {
    if std::env::var_os(PROBE).is_some() {
        return;
    }
    let mut fds = [0; 2];
    // SAFETY: a two-slot buffer for the pipe's ends.
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "inherited_descriptor_is_closed_in_the_child", "--nocapture"])
        .env(PROBE, fds[1].to_string())
        .env("NEXTEST_RUN_ID", "inherited-pipe-probe")
        .status()
        .unwrap();
    // SAFETY: this process owns both ends.
    unsafe {
        libc::close(fds[0]);
        libc::close(fds[1]);
    }
    assert!(status.success(), "the child kept the inherited pipe: {status}");
}
