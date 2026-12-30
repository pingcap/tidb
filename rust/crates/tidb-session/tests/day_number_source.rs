//! Day-number conversions: TO_DAYS('2024-01-01') = 739251 (the standard
//! proleptic Gregorian day number), FROM_DAYS inverts it exactly, and
//! TO_SECONDS answers on a whole-day boundary.

use crate::support::try_tagged_70 as try_sql;
use tidb_session::Session;

#[test]
fn day_number_inversion() {
    let mut session = Session::new();

    assert_eq!(try_sql(&mut session, "select to_days('2024-01-01')"), "i:739251");

    // FROM_DAYS of the day number restores the original date (year 2000+).
    let restored = try_sql(&mut session, "select from_days(to_days('2000-01-01'))");
    assert!(restored.contains("2000 1 1"), "{restored}");

    // TO_SECONDS of a midnight date lands on a whole-day boundary.
    assert_eq!(
        try_sql(&mut session, "select to_seconds('2024-01-01') % 86400"),
        "i:0"
    );
}
