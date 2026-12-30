// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.


//! Go `chunk.Row`'s getters, for a row of an internal statement's result.

use crate::{CoreTime, Datum, Time, TimeType};

/// Getters over a row of datums, named as a chunk row's: each answers its
/// zero value for a NULL cell, and for a cell the row does not have.
pub trait DatumRow {
    /// Go `Row.IsNull`.
    fn is_null(&self, index: usize) -> bool;
    /// Go `Row.GetInt64`.
    fn get_int64(&self, index: usize) -> i64;
    /// Go `Row.GetUint64`.
    fn get_uint64(&self, index: usize) -> u64;
    /// Go `Row.GetFloat64`.
    fn get_float64(&self, index: usize) -> f64;
    /// Go `Row.GetBytes`.
    fn get_bytes(&self, index: usize) -> &[u8];
    /// Go `Row.GetString`, and `GetEnum(index).String()` of an ENUM cell.
    fn get_string(&self, index: usize) -> String;
    /// Go `Row.GetTime`: NULL is the zero time.
    fn get_time(&self, index: usize) -> Time;
}

impl DatumRow for [Datum] {
    fn is_null(&self, index: usize) -> bool {
        self.get(index).is_none_or(Datum::is_null)
    }

    fn get_int64(&self, index: usize) -> i64 {
        self.get(index).map_or(0, Datum::get_int64)
    }

    fn get_uint64(&self, index: usize) -> u64 {
        self.get_int64(index) as u64
    }

    fn get_float64(&self, index: usize) -> f64 {
        self.get(index).and_then(Datum::as_real).unwrap_or_default()
    }

    fn get_bytes(&self, index: usize) -> &[u8] {
        self.get(index).map_or(&[], Datum::go_bytes)
    }

    fn get_string(&self, index: usize) -> String {
        String::from_utf8_lossy(self.get_bytes(index)).into_owned()
    }

    fn get_time(&self, index: usize) -> Time {
        match self.get(index) {
            Some(Datum::Time(value)) => *value,
            _ => Time::new(CoreTime::from_raw(0), TimeType::DateTime, 0).expect("the zero time is valid"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn getters_answer_the_zero_value_without_a_cell() {
        let row = [
            Datum::Int(-1),
            Datum::UInt(u64::MAX),
            Datum::new_string_datum("a"),
            Datum::new_bytes_datum(vec![0xff]),
            Datum::Real(1.5),
            Datum::Null,
        ];
        let row = &row[..];
        assert_eq!((row.get_int64(0), row.get_int64(1), row.get_int64(5), row.get_int64(9)), (-1, -1, 0, 0));
        assert_eq!((row.get_uint64(0), row.get_uint64(1)), (u64::MAX, u64::MAX));
        assert_eq!((row.get_string(2).as_str(), row.get_string(3).as_str(), row.get_string(5).as_str()), ("a", "\u{fffd}", ""));
        assert_eq!((row.get_bytes(3), row.get_bytes(9)), (&[0xff][..], &[][..]));
        assert_eq!((row.get_float64(4), row.get_float64(5)), (1.5, 0.0));
        assert_eq!([0, 5, 9].map(|index| row.is_null(index)), [false, true, true]);
    }
}
