//! Helpers of several `tidb-schemacmp` integration tests.

use tidb_schemacmp::IncompatibleError;

pub(crate) fn assert_regexp(pattern: &str, error: &IncompatibleError) {
    let re = regex::Regex::new(pattern).expect("the Go test pattern compiles");
    assert!(
        re.is_match(&error.to_string()),
        "error {error:?} does not match {pattern:?}"
    );
}
