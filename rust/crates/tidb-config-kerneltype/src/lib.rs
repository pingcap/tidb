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

//! Transcreation of Go `pkg/config/kerneltype`: the kernel type (Classic or
//! NextGen) chosen at compile time.
//!
//! The Classic kernel is TiDB's original shared-nothing architecture: each
//! TiKV instance owns its local storage and compute resources. This provides
//! horizontal scalability and fault tolerance but does not use shared object
//! storage and requires local storage to be managed on every node.
//!
//! The NextGen cloud-native kernel uses shared storage for the data plane,
//! typically object storage such as Amazon S3 as the source of truth.
//!
//! Go selects via the `nextgen` build tag; the Rust crate uses the
//! equivalent cargo feature `nextgen`. Kernel type is a binary-wide build
//! choice; components built for different kernel types cannot be mixed.
//!
//! Test builds enable the `test-kernel` feature, which reads the kernel type
//! once per process from [`TEST_KERNEL_ENV`] instead: Go runs its tests under
//! each build tag, and here one set of test binaries runs under both.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

const CLASSIC_KERNEL_NAME: &str = "Classic";
const NEXTGEN_KERNEL_NAME: &str = "Next Generation";

/// The environment variable a test build takes its kernel type from:
/// `nextgen` or `classic`; unset is the kernel type it was built with.
#[cfg(feature = "test-kernel")]
pub const TEST_KERNEL_ENV: &str = "TIDB_TEST_KERNEL";

/// Whether the current kernel type is NextGen (Go `IsNextGen`).
#[cfg(not(feature = "test-kernel"))]
#[inline]
pub fn is_next_gen() -> bool {
    cfg!(feature = "nextgen")
}

/// Whether the current kernel type is NextGen (Go `IsNextGen`).
#[cfg(feature = "test-kernel")]
#[inline]
pub fn is_next_gen() -> bool {
    static NEXT_GEN: std::sync::LazyLock<bool> =
        std::sync::LazyLock::new(|| test_kernel_is_next_gen(std::env::var_os(TEST_KERNEL_ENV).as_deref()));
    *NEXT_GEN
}

/// An unknown value fails the test: read as classic, it would pass a NextGen
/// run that never ran NextGen.
#[cfg(feature = "test-kernel")]
fn test_kernel_is_next_gen(value: Option<&std::ffi::OsStr>) -> bool {
    match value.map(|value| value.to_string_lossy()).as_deref() {
        None => cfg!(feature = "nextgen"),
        Some("nextgen") => true,
        Some("classic") => false,
        Some(other) => panic!("{TEST_KERNEL_ENV}={other}: want nextgen or classic"),
    }
}

/// Whether the current kernel type is Classic (Go `IsClassic`).
#[inline]
pub fn is_classic() -> bool {
    !is_next_gen()
}

/// The name of the current kernel type (Go `Name`).
pub fn name() -> &'static str {
    if is_next_gen() {
        NEXTGEN_KERNEL_NAME
    } else {
        CLASSIC_KERNEL_NAME
    }
}

/// Whether the given PD kernel type matches this instance (Go `IsMatch`).
/// Old PD versions report an empty kernel type; treat that as Classic.
pub fn is_match(pd_kernel_type: &str) -> bool {
    if pd_kernel_type.is_empty() {
        return CLASSIC_KERNEL_NAME == name();
    }
    pd_kernel_type == name()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kernel_type() {
        assert_eq!(!is_classic(), is_next_gen());
        assert_eq!(is_classic(), !is_next_gen());
    }

    #[test]
    fn matches() {
        if is_classic() {
            assert!(is_match(""));
            assert!(is_match("Classic"));
        } else {
            assert!(is_match("Next Generation"));
        }
        assert!(!is_match("Unknown"));
    }

    #[test]
    fn a_test_build_takes_its_kernel_type_from_the_environment() {
        let read = |value: &str| test_kernel_is_next_gen(Some(value.as_ref()));
        assert!(read("nextgen"));
        assert!(!read("classic"));
        assert!(std::panic::catch_unwind(|| read("next-gen")).is_err());
        assert_eq!(test_kernel_is_next_gen(None), cfg!(feature = "nextgen"));
        assert_eq!(is_next_gen(), test_kernel_is_next_gen(std::env::var_os(TEST_KERNEL_ENV).as_deref()));
    }
}
