//! Multibyte string semantics: CHAR_LENGTH counts characters while
//! OCTET_LENGTH counts bytes ('中a' = 2 chars, 4 bytes); SUBSTRING/MID are
//! character-positioned; CONVERT ... USING transcodes.

use crate::support::tagged_rows as rows;
use tidb_session::Session;

#[test]
fn char_vs_byte_lengths() {
    let mut session = Session::new();

    assert_eq!(
        rows(&mut session, "select char_length('中a'), octet_length('中a')"),
        "i:2|i:4"
    );

    // Positions are in characters, not bytes: both answers include '中'.
    assert_eq!(
        rows(&mut session, "select substring('中abc', 1, 2), mid('中abc', 2, 2)"),
        "s:中a|s:ab"
    );

    assert_eq!(rows(&mut session, "select convert('ab' using ascii)"), "s:ab");
}
