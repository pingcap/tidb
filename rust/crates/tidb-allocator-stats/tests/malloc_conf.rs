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

//! The server's Linux allocator tuning and heap profiler share one C symbol.
#![cfg(all(target_os = "linux", feature = "jemalloc"))]

use tidb_jemalloc as _;

#[test]
fn linux_tuning_and_heap_profiling_link_together() {
    // Pull the statistics implementation into the same binary as the allocator.
    let _ = tidb_allocator_stats::sample();
    unsafe extern "C" {
        #[link_name = "_rjem_malloc_conf"]
        static MALLOC_CONF: *const std::ffi::c_char;
    }
    // SAFETY: jemalloc's configuration is a static C string or a null pointer.
    let conf = unsafe {
        assert!(!MALLOC_CONF.is_null());
        std::ffi::CStr::from_ptr(MALLOC_CONF)
    };
    let options = conf.to_str().unwrap();
    for expected in ["prof:true", "prof_active:false", "oversize_threshold:0", "thp:always", "tcache_nslots_large:100"] {
        assert!(options.split(',').any(|option| option == expected), "{expected} missing from {options}");
    }
}
