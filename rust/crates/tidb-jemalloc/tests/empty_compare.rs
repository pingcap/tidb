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

//! The `bcmp` this binary compares strings with is the crate's, not libc's.

#![allow(unsafe_code)]

use std::ffi::{c_int, c_void, CStr};
use std::hint::black_box;

use tidb_jemalloc as _;

unsafe extern "C" {
    fn bcmp(a: *const c_void, b: *const c_void, len: usize) -> c_int;
}

#[test]
fn strings_compare_with_this_binarys_bcmp() {
    let mut found: libc::Dl_info = unsafe { std::mem::zeroed() };
    // SAFETY: `dladdr` only looks the address up.
    assert_ne!(unsafe { libc::dladdr(bcmp as *const c_void, &raw mut found) }, 0);
    let mut own: libc::Dl_info = unsafe { std::mem::zeroed() };
    // SAFETY: as above.
    assert_ne!(unsafe { libc::dladdr(strings_compare_with_this_binarys_bcmp as *const c_void, &raw mut own) }, 0);
    // SAFETY: `dladdr` found both images, whose names are C strings.
    let image = |info: &libc::Dl_info| unsafe { CStr::from_ptr(info.dli_fname) }.to_owned();
    assert_eq!(image(&found), image(&own));
}

#[test]
fn equality_is_unchanged() {
    let equal = |a: &str, b: &str| black_box(a) == black_box(b);
    assert!(equal(&String::new(), &String::new()));
    assert!(equal("", &"abc"[..0]));
    for len in 1..200 {
        let a = "x".repeat(len);
        assert!(equal(&a, &a.clone()));
        for at in [0, len / 2, len - 1] {
            let mut b = a.clone().into_bytes();
            b[at] = b'y';
            assert!(!equal(&a, std::str::from_utf8(&b).unwrap()), "{len} {at}");
        }
    }
}
