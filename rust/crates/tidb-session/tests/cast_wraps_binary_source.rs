//! CAST wraps across the signed boundary both ways (-1 AS UNSIGNED,
//! MaxUint64 AS SIGNED), DECIMAL(n,1) rounds to the declared shape, and the
//! BINARY operator forces a byte-exact comparison (which utf8mb4_bin
//! already is).

use crate::support::tagged_rows as rows;
use tidb_session::Session;

#[test]
fn cast_boundaries_and_binary_operator() {
    let mut session = Session::new();

    assert_eq!(
        rows(&mut session, "select cast(-1 as unsigned), cast(18446744073709551615 as signed)"),
        "u:18446744073709551615|i:-1"
    );
    assert_eq!(rows(&mut session, "select cast(123 as char)"), "s:123");
    assert_eq!(rows(&mut session, "select cast('1.999' as decimal(3,1))"), "d:2.0");
    assert_eq!(
        rows(&mut session, "select 'abc' = binary 'ABC', 'abc' = 'ABC'"),
        "i:0|i:0"
    );
}
