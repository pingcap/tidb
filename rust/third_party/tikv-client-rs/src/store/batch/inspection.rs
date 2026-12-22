// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use super::{Duration, Instant, BATCH_REQUEST_INSPECT_INTERVAL};

/// The sampled age can exceed the uptime of a newly started monotonic
/// clock. Schedule the remaining delay without constructing a past instant.
pub(super) fn first_deadline(now: Instant, age: Duration) -> Instant {
    now + (BATCH_REQUEST_INSPECT_INTERVAL - age)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::monotonic::nanotime;

    #[test]
    fn first_inspection_preserves_jitter_on_a_fresh_clock() {
        // Move close to zero even on platforms where the counter has been
        // running since boot. The two readings are on the same clock.
        let ticks = nanotime();
        let now = Instant::now() - Duration::from_nanos(ticks);
        let tick = Duration::from_nanos(1);
        let age = BATCH_REQUEST_INSPECT_INTERVAL - tick;
        assert!(now.checked_sub(age).is_none());
        assert_eq!(first_deadline(now, age), now + tick);
        assert_eq!(
            first_deadline(now, Duration::ZERO),
            now + BATCH_REQUEST_INSPECT_INTERVAL
        );
        let later = now + BATCH_REQUEST_INSPECT_INTERVAL;
        assert_eq!(
            first_deadline(later, age),
            (later - age) + BATCH_REQUEST_INSPECT_INTERVAL
        );
    }
}
