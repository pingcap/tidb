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

//! testify's `require.Eventually` and `require.Never`, which Go's tests wait
//! with. The condition runs on the caller, not on a goroutine of its own.

use std::time::{Duration, Instant};

/// Go `require.Eventually(t, condition, waitFor, tick)`: polls `condition`
/// every `tick` until it holds, and panics when it does not within `wait_for`.
#[track_caller]
pub fn eventually(condition: impl FnMut() -> bool, wait_for: Duration, tick: Duration) {
    eventuallyf(condition, wait_for, tick, "");
}

/// Go `require.Eventuallyf`: [`eventually`] with a message of the caller.
#[track_caller]
pub fn eventuallyf(mut condition: impl FnMut() -> bool, wait_for: Duration, tick: Duration, msg: impl std::fmt::Display) {
    let deadline = Instant::now() + wait_for;
    while !condition() {
        assert!(Instant::now() < deadline, "Condition never satisfied in {wait_for:?}: {msg}");
        crate::proc::sleep(tick);
    }
}

/// Go `require.Never(t, condition, waitFor, tick)`: panics when `condition`
/// holds at a poll within `wait_for`.
#[track_caller]
pub fn never(mut condition: impl FnMut() -> bool, wait_for: Duration, tick: Duration) {
    let deadline = Instant::now() + wait_for;
    while Instant::now() < deadline {
        assert!(!condition(), "Condition satisfied");
        crate::proc::sleep(tick);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TICK: Duration = Duration::from_millis(1);

    #[test]
    fn eventually_polls_until_the_condition_holds() {
        let mut polls = 0;
        eventually(|| { polls += 1; polls == 3 }, Duration::from_secs(60), TICK);
        assert_eq!(polls, 3);
        never(|| false, TICK, TICK);
    }

    #[test]
    #[should_panic(expected = "Condition never satisfied in 1ms: the owner")]
    fn eventually_gives_up() {
        eventuallyf(|| false, TICK, TICK, "the owner");
    }

    #[test]
    #[should_panic(expected = "Condition satisfied")]
    fn never_refuses_a_condition_that_holds() {
        never(|| true, Duration::from_secs(60), TICK);
    }
}
