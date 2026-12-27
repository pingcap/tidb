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

use tidb_autoid::shard_id_format::ShardIdFormat;
use tidb_autoid::{AutoIdError, AutoIdStoreError};
use super::{TableCommon, TableAutoId};
use tidb_datatype::Datum;

/// The persisted bit layout of one `AUTO_RANDOM` handle column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AutoRandomSpec {
    /// The column whose value is generated.
    pub offset: usize,
    /// Bits occupied by the random shard.
    pub shard_bits: u64,
    /// Bits of the integer domain TiDB may use, including the sign bit.
    pub range_bits: u64,
    /// Whether the handle column is unsigned.
    pub unsigned: bool,
}

impl AutoRandomSpec {
    /// Go `NewShardIDFormat` over the column's type and the table's bits.
    #[must_use]
    pub const fn format(self) -> ShardIdFormat {
        ShardIdFormat::new(self.unsigned, self.shard_bits, self.range_bits)
    }
}

/// An `AUTO_RANDOM` counter could not be rebased or redefined.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AutoRandomError {
    /// A rebase was requested for a table without AUTO_RANDOM.
    NotApplicable,
    /// The requested base does not fit the increasing portion.
    RebaseOverflow {
        /// The requested next base.
        base: i64,
        /// The greatest base the layout accepts.
        maximum: u64,
    },
    /// A schema change violates TiDB's AUTO_RANDOM definition rules.
    InvalidDefinition(String),
    /// The increasing ID source failed or exhausted its assigned bit range.
    AutoId(AutoIdError),
}

impl TableCommon {
    /// Installs the table's persisted `AUTO_RANDOM` layout.
    pub fn set_auto_random(&mut self, spec: AutoRandomSpec) {
        self.auto_random = Some(spec);
        self.auto_random_id.set_unsigned(spec.unsigned);
    }

    /// Installs the distinct random-ID allocator owned by the storage tier.
    pub fn set_auto_random_id(&mut self, shared: TableAutoId) {
        self.auto_random_id = shared.0.into();
        if let Some(spec) = self.auto_random {
            self.auto_random_id.set_unsigned(spec.unsigned);
        }
    }

    /// The table's auto-random layout, if one is configured.
    #[must_use]
    pub const fn auto_random(&self) -> Option<AutoRandomSpec> {
        self.auto_random
    }

    /// Go `NextGlobalAutoID` of the auto-random allocator, which SHOW CREATE
    /// TABLE prints as `AUTO_RANDOM_BASE`.
    pub fn next_auto_random_for_show(&self) -> Result<Option<u64>, AutoIdStoreError> {
        self.auto_random
            .map(|_| self.auto_random_id.next_global_auto_id())
            .transpose()
    }

    /// Go `InsertValues.allocAutoRandomID`: a new id, whose incremental bits
    /// come from the counter and whose shard bits from `shard`, asked once an
    /// id was allocated. [`AutoIdError::Exhausted`] when the incremental bits
    /// are used up (Go `ErrAutoRandReadFailed`).
    ///
    /// # Errors
    ///
    /// The allocator's.
    pub fn alloc_auto_random_id(
        &self,
        step: (u64, u64),
        shard: impl FnOnce() -> u64,
    ) -> Result<u64, AutoIdError> {
        let format = self.auto_random.ok_or(AutoIdError::Exhausted)?.format();
        // Go passes the session's increment and offset as they are: only
        // AUTO_INCREMENT's `getIncrementAndOffset` ignores an offset larger
        // than the increment.
        let incremental = self.auto_random_id.alloc(step.0, step.1)?;
        if incremental > format.incremental_mask() as u64 {
            return Err(AutoIdError::Exhausted);
        }
        Ok(format.compose(shard() as i64, incremental as i64) as u64)
    }

    /// Go `InsertValues.rebaseAutoRandomID`: a written id moves the counter
    /// past its incremental bits, a negative one does not. The store crossing
    /// reserves a window.
    ///
    /// # Errors
    ///
    /// The allocator's.
    pub fn rebase_auto_random_id(&self, id: u64) -> Result<(), AutoIdStoreError> {
        let Some(spec) = self.auto_random.filter(|_| id as i64 >= 0) else {
            return Ok(());
        };
        self.auto_random_id.rebase_allocating(id & spec.format().incremental_mask() as u64)
    }

    /// Rebases the distinct increasing counter after an UPDATE writes the
    /// auto-random column explicitly.
    pub(crate) fn rebase_auto_random_from_row(
        &self,
        row: &[Datum],
    ) -> Result<(), super::KvTableError> {
        let Some(spec) = self.auto_random else {
            return Ok(());
        };
        let id = row.get(spec.offset).map_or(0, |value| super::auto_increment::get_auto_record_id(value, false));
        self.rebase_auto_random_id(id)
            .map_err(|error| super::KvTableError::Mysql(error.into()))
    }
}
