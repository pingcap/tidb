//! FORMAT's thousands separators with rounding at the digit count, and
//! ROUND with negative digits: TiDB's FLOAT path rounds half away (2.5 ->
//! 3) while the exact-DECIMAL path rounds half-even (1250, -2 -> 1200) —
//! both oracle conventions, pinned side by side.

use crate::support::try_tagged_60 as try_sql;
use tidb_session::Session;

#[test]
fn thousands_separators_and_negative_digits() {
    let mut session = Session::new();

    assert_eq!(try_sql(&mut session, "select format(1234567.891, 2)"), "s:1,234,567.89");
    // Zero digits: rounded, no decimal point.
    assert_eq!(try_sql(&mut session, "select format(1234567.891, 0)"), "s:1,234,568");

    // Negative digits zero out integer positions.
    assert_eq!(try_sql(&mut session, "select round(1234, -2)"), "i:1200");
    // Go master `roundIntWithFrac` (06441e2a681): integers round half away
    // from zero, so 1250 is 1300.
    assert_eq!(try_sql(&mut session, "select round(1250, -2)"), "i:1300");

    // The float path rounds half away from zero.
    assert_eq!(try_sql(&mut session, "select round(2.5), round(-2.5)"), "d:3|d:-3");
}
