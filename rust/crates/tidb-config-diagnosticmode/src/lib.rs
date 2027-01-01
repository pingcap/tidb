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

//! Go `pkg/config/diagnosticmode`: whether this process is a diagnostic
//! instance, which answers queries on a cluster without changing it.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::sync::atomic::{AtomicU32, Ordering};

/// Go `ErrDDLNotAllowed`: a diagnostic instance was asked to run DDL.
pub const ERR_DDL_NOT_ALLOWED: &str = "DDL operations are not allowed in diagnostic mode";

/// Go `modeState`.
const MODE_UNINITIALIZED: u32 = 0;
const MODE_DISABLED: u32 = 1;
const MODE_ENABLED: u32 = 2;

static CURRENT_MODE: AtomicU32 = AtomicU32::new(MODE_UNINITIALIZED);

/// Go `Initialize` sets the process-wide diagnostic mode during TiDB startup.
///
/// # Errors
///
/// The mode was already set to the other value.
pub fn initialize(enabled: bool) -> Result<(), String> {
    let desired = state_for(enabled);
    match CURRENT_MODE.load(Ordering::SeqCst) {
        MODE_UNINITIALIZED => {
            CURRENT_MODE.store(desired, Ordering::SeqCst);
            Ok(())
        }
        current if current == desired => Ok(()),
        current => Err(format!(
            "diagnostic mode is already initialized as {} and cannot be changed to {}",
            state_name(current),
            state_name(desired)
        )),
    }
}

/// Go `Enabled`: whether the process runs in diagnostic mode; false before
/// [`initialize`].
#[must_use]
pub fn enabled() -> bool {
    CURRENT_MODE.load(Ordering::Relaxed) == MODE_ENABLED
}

/// Go `SetForTest` overrides the mode until the guard is dropped. Tests using
/// it must not share their process with tests that read the mode.
///
/// # Panics
///
/// Outside a test build.
#[must_use]
pub fn set_for_test(enabled: bool) -> impl Drop {
    assert!(
        tidb_intest::in_test(),
        "diagnosticmode.SetForTest can only be called in tests built with the intest tag"
    );
    let previous = CURRENT_MODE.swap(state_for(enabled), Ordering::SeqCst);
    tidb_goruntime::defer(move || CURRENT_MODE.store(previous, Ordering::SeqCst))
}

fn state_for(enabled: bool) -> u32 {
    if enabled { MODE_ENABLED } else { MODE_DISABLED }
}

/// Go `modeState.String`.
fn state_name(state: u32) -> &'static str {
    match state {
        MODE_UNINITIALIZED => "uninitialized",
        MODE_DISABLED => "disabled",
        _ => "enabled",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestInitialize` and `TestSetForTest`, in one test: they change the
    /// state of the process.
    #[test]
    fn test_initialize_and_set_for_test() {
        for (value, other) in [(false, "cannot be changed to enabled"), (true, "cannot be changed to disabled")] {
            CURRENT_MODE.store(MODE_UNINITIALIZED, Ordering::SeqCst);
            assert!(!enabled());
            for _ in 0..2 {
                initialize(value).unwrap();
                assert_eq!(enabled(), value);
            }
            assert!(initialize(!value).unwrap_err().contains(other));
            assert_eq!(enabled(), value);
        }

        CURRENT_MODE.store(MODE_UNINITIALIZED, Ordering::SeqCst);
        let restore = set_for_test(true);
        assert!(enabled());
        drop(restore);
        assert!(!enabled());
    }
}
