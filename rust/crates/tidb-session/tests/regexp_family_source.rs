//! The REGEXP family: RLIKE/REGEXP matching, REGEXP_REPLACE with a global
//! character-class substitution, REGEXP_SUBSTR extracting the first match,
//! REGEXP_INSTR's 1-based position, and the case-insensitive REGEXP_LIKE.

use crate::support::try_tagged_60 as try_sql;
use tidb_session::Session;

#[test]
fn regexp_operators_and_functions() {
    let mut session = Session::new();

    assert_eq!(
        try_sql(&mut session, "select 'hello' regexp '^h.*o$', 'hello' rlike 'xyz'"),
        "i:1|i:0"
    );
    // Every digit is replaced.
    assert_eq!(
        try_sql(&mut session, "select regexp_replace('a1b2', '[0-9]', '#')"),
        "s:a#b#"
    );
    assert_eq!(
        try_sql(&mut session, "select regexp_substr('abc123def', '[0-9]+')"),
        "s:123"
    );
    // The first match starts at character 4 (1-based).
    assert_eq!(
        try_sql(&mut session, "select regexp_instr('abc123', '[0-9]+')"),
        "i:4"
    );
    assert_eq!(
        try_sql(&mut session, "select regexp_like('Hello', '^[hH]')"),
        "i:1"
    );
}

#[test]
fn shared_go_boundaries_reach_sql() {
    let mut session = Session::new();
    assert_eq!(
        try_sql(
            &mut session,
            r"select regexp_like('١', '\\d'), regexp_like('é', '\\w'), regexp_like('a', '[a-z&&b]')"
        ),
        "i:0|i:0|i:1"
    );
    assert_eq!(
        try_sql(
            &mut session,
            "select from_unixtime(-0.5), from_unixtime(-0.5, '%Y')"
        ),
        "Null|Null"
    );
    assert_eq!(
        try_sql(
            &mut session,
            "select upper(convert('é' using gbk)), lower(convert('ς' using gb18030))"
        ),
        "s:é|s:σ"
    );
}
