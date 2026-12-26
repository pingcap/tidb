// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `autoid.ShardIDFormat` (`pkg/meta/autoid/autoid.go`).

/// Go `RowIDBitLength`: the bits of a BIGINT row id.
pub const ROW_ID_BIT_LENGTH: u64 = 64;

/// Go `ShardIDFormat`: how a sharded row id or AUTO_RANDOM value splits into
/// `[sign bit][reserved][shard][incremental]`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShardIdFormat {
    /// Go `ShardBits`.
    pub shard_bits: u64,
    /// Go `IncrementalBits`.
    pub incremental_bits: u64,
}

impl ShardIdFormat {
    /// Go `NewShardIDFormat` for a column that is `unsigned` or not; no
    /// `range_bits` means BIGINT's length. The arithmetic wraps, as Go's does.
    #[must_use]
    pub const fn new(unsigned: bool, shard_bits: u64, range_bits: u64) -> Self {
        let range_bits = if range_bits == 0 { ROW_ID_BIT_LENGTH } else { range_bits };
        let incremental_bits = range_bits.wrapping_sub(shard_bits).wrapping_sub(!unsigned as u64);
        Self { shard_bits, incremental_bits }
    }

    /// The format of `_tidb_rowid`, a signed BIGINT.
    #[must_use]
    pub const fn of_row_id(shard_row_id_bits: u64) -> Self {
        Self::new(false, shard_row_id_bits, ROW_ID_BIT_LENGTH)
    }

    /// Go `IncrementalMask`: ones over the incremental part.
    #[must_use]
    pub const fn incremental_mask(self) -> i64 {
        shl(1, self.incremental_bits).wrapping_sub(1)
    }

    /// Go `Compose`: the id of `shard` and an incremental part.
    #[must_use]
    pub const fn compose(self, shard: i64, id: i64) -> i64 {
        shl(shard & shl(1, self.shard_bits).wrapping_sub(1), self.incremental_bits) | id
    }
}

/// Go's `<<`: shifting by the width or more leaves nothing.
const fn shl(value: i64, bits: u64) -> i64 {
    if bits < 64 {
        value << bits
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::ShardIdFormat;

    #[test]
    fn a_row_id_keeps_the_sign_bit_and_its_shard_apart() {
        let format = ShardIdFormat::of_row_id(5);
        assert_eq!(format.incremental_bits, 58);
        assert_eq!(((1 << 62) + 5) & format.incremental_mask(), 5);
        assert_eq!(format.compose(0b10_0001, 7), (1 << 58) | 7);
        assert_eq!(ShardIdFormat::of_row_id(0).incremental_mask(), i64::MAX);
        assert_eq!(ShardIdFormat::of_row_id(0).compose(3, 9), 9);
    }

    #[test]
    fn an_auto_random_range_leaves_its_reserved_bits_out() {
        assert_eq!(ShardIdFormat::new(true, 5, 0).incremental_bits, 59);
        assert_eq!(ShardIdFormat::new(false, 5, 54).incremental_bits, 48);
        assert_eq!(ShardIdFormat::new(true, 0, 64).incremental_mask(), -1);
    }
}
