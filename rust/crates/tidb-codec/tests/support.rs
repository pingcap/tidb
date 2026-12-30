//! Helpers of several `tidb-codec` integration tests.

use tidb_rowcodec::{encode_row, RowChecksumPolicy};
use tidb_datatype::{Datum, Decimal};

/// Encodes a row whose values are already in their column's stored form.
pub(crate) fn encode(columns: &[(i64, Option<&[u8]>)], buffer: &mut Vec<u8>) {
    let ids: Vec<i64> = columns.iter().map(|(id, _)| *id).collect();
    let values: Vec<Datum> =
        columns.iter().map(|(_, value)| value.map_or(Datum::Null, |bytes| Datum::new_bytes_datum(bytes.to_vec()))).collect();
    encode_row(None, &ids, &values, &RowChecksumPolicy::None, buffer).unwrap();
}

pub(crate) fn parse_decimal(literal: &str) -> Decimal {
    match literal.strip_prefix('-') {
        Some(magnitude) => Decimal::from_literal(magnitude).negate(),
        None => Decimal::from_literal(literal),
    }
}

/// The bytes of `name`'s line in a fixture of `name=hex` lines.
pub(crate) fn fixture(lines: &str, name: &str) -> Vec<u8> {
    let hex = lines
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix('='))
        .unwrap_or_else(|| panic!("fixture has no {name} entry"));
    assert!(hex.len().is_multiple_of(2), "{name} is not whole bytes");
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap_or_else(|_| panic!("{name} is not hex")))
        .collect()
}
