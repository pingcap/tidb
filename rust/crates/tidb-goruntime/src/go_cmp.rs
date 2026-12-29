// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! Go's `cmp` package.

use std::cmp::Ordering;

/// Go `cmp.Compare` of two float64s: a NaN is less than any non-NaN and
/// equal to a NaN, and the two zeros are equal.
#[must_use]
pub fn compare_float64(left: f64, right: f64) -> Ordering {
    left.partial_cmp(&right).unwrap_or_else(|| right.is_nan().cmp(&left.is_nan()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compare_float64_puts_nan_first() {
        assert_eq!(compare_float64(f64::NAN, 1.0), Ordering::Less);
        assert_eq!(compare_float64(1.0, f64::NAN), Ordering::Greater);
        assert_eq!(compare_float64(f64::NAN, f64::NAN), Ordering::Equal);
        assert_eq!(compare_float64(2.0, 1.0), Ordering::Greater);
        assert_eq!(compare_float64(0.0, -0.0), Ordering::Equal);
    }
}
