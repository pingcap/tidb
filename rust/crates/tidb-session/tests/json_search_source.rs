//! JSON_SEARCH: 'one' returns the first matching path, 'all' returns every
//! matching path as an array — with %-wildcards supported.

use crate::support::try_tagged_70 as try_sql;
use tidb_session::Session;

#[test]
fn one_and_all_modes() {
    let mut session = Session::new();

    // 'one': the first path whose value matches the pattern.
    assert_eq!(
        try_sql(
            &mut session,
            "select json_search('{\"a\": \"xyz\", \"b\": \"abc\"}', 'one', '%y%')"
        ),
        // JSON_SEARCH returns JSON, as in Go: the path is a JSON string.
        "j:\"$.a\""
    );

    // 'all': every matching path.
    assert_eq!(
        try_sql(
            &mut session,
            "select json_search('{\"a\": \"xy\", \"b\": \"xy\"}', 'all', 'xy')"
        ),
        "j:[\"$.a\", \"$.b\"]"
    );

    // No match: NULL.
    assert_eq!(
        try_sql(
            &mut session,
            "select json_search('{\"a\": \"xyz\"}', 'one', 'missing')"
        ),
        "Null"
    );
}
