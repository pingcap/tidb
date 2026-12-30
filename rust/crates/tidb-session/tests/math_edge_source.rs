//! Math edge semantics: SQRT of a negative is NULL, POW of a negative base
//! with a fractional exponent raises the out-of-range error, and SIGN/ABS
//! follow the usual sign rules.

use crate::support::try_tagged as try_sql;
use tidb_session::Session;

#[test]
fn sqrt_pow_sign_edges() {
    let mut session = Session::new();

    assert_eq!(try_sql(&mut session, "select sqrt(9), sqrt(2), sqrt(-1)").contains("Null"), true);
    assert_eq!(
        try_sql(&mut session, "select pow(2, 10), pow(2, -2)").contains("1024"),
        true
    );

    // Negative base with fractional exponent: out of range, not NaN.
    let error = try_sql(&mut session, "select pow(-2, 0.5)");
    assert!(error.contains("out of range"), "{error}");

    assert_eq!(
        try_sql(&mut session, "select sign(-3), sign(0), sign(2.5), abs(-4)"),
        "i:-1|i:0|i:1|i:4"
    );
}
