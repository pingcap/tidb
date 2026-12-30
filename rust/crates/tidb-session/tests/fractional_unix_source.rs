//! Fractional UNIX_TIMESTAMP: MySQL returns a DECIMAL whose scale tracks
//! the input's fsp — '.5' yields X.5 and '.4' yields X.4 — while an
//! integral timestamp stays an integer.

use crate::support::try_tagged_70 as try_sql;
use tidb_session::Session;

#[test]
fn fractional_timestamp_scale() {
    let mut session = Session::new();
    // The epoch values below are 2024-01-01 00:00:00 at UTC+8. UNIX_TIMESTAMP
    // reads its argument in the session zone, which defaults to the host's
    // (`SYSTEM`), so pin the zone instead of depending on the machine.
    session.run("SET time_zone = '+08:00'").unwrap();

    // An integral timestamp is an integer.
    assert_eq!(
        try_sql(&mut session, "select unix_timestamp('2024-01-01 00:00:00')"),
        "i:1704038400"
    );

    // A .5 fraction extends to DECIMAL scale 1; the base second is exact.
    let half = try_sql(&mut session, "select unix_timestamp('2024-01-01 00:00:00.5')");
    assert!(half.contains("d:1704038400.5"), "{half}");

    // A .4 fraction truncates the base second with .4.
    let point4 = try_sql(&mut session, "select unix_timestamp('2024-01-01 00:00:00.4')");
    assert!(point4.contains("d:1704038400.4"), "{point4}");
}
