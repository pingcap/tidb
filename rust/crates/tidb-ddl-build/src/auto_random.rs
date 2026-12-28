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

use tidb_table::tables::AutoRandomError;
use tidb_autoid::AutoIdError;
use tidb_terror::MysqlError;

/// Go `extractAutoRandomBitsFromColDef` with `AutoRandomShardBitsNormalize`
/// and `AutoRandomRangeBitsNormalize`: (0, 0) without AUTO_RANDOM.
pub fn extract_auto_random_bits_from_col_def(
    column: &tidb_ast::ColumnDef,
) -> Result<(u64, u64), MysqlError> {
    let Some(option) = column.options.iter().find_map(|option| match option {
        tidb_ast::ColumnOption::AutoRandom(option) => Some(option),
        _ => None,
    }) else {
        return Ok((0, 0));
    };
    let shard_bits = option.shard_bits.unwrap_or(5);
    if shard_bits == 0 {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_INVALID_AUTO_RANDOM.gen_with_stack_by_args(&[
                "the value of auto_random should be positive".into(),
            ]),
        ));
    }
    if shard_bits > 15 {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_INVALID_AUTO_RANDOM.gen_with_stack_by_args(&[(format!(
                "max allowed auto_random shard bits is 15, but got {shard_bits} on column `{}`",
                column.name
            ))
            .into()]),
        ));
    }
    let range_bits = option.range_bits.unwrap_or(64);
    if !(32..=64).contains(&range_bits) {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_INVALID_AUTO_RANDOM.gen_with_stack_by_args(&[(format!(
                "auto_random range bits must be between 32 and 64, but got {range_bits}"
            ))
            .into()]),
        ));
    }
    Ok((shard_bits, range_bits))
}

/// Maps the allocator-layer AUTO_RANDOM failure to TiDB's client error.
pub fn rebase_error(error: AutoRandomError) -> MysqlError {
    match error {
        AutoRandomError::NotApplicable => tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_INVALID_AUTO_RANDOM.gen_with_stack_by_args(&[("alter auto_random_base of a non auto_random table".to_owned()).to_string().into()])),
        AutoRandomError::RebaseOverflow { base, maximum } => tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_INVALID_AUTO_RANDOM.gen_with_stack_by_args(&[(format!(
                "alter auto_random_base to {base} overflows the incremental bits, max allowed base is {maximum}"
            )).to_string().into()])),
        AutoRandomError::InvalidDefinition(reason) => tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_INVALID_AUTO_RANDOM.gen_with_stack_by_args(&[reason.to_string().into()])),
        AutoRandomError::AutoId(AutoIdError::Exhausted) => tidb_terror::MysqlError::from_terror(&tidb_autoid::autoid_errors::ERR_AUTOINC_READ_FAILED.gen_with_stack_by_args(&[])),
        AutoRandomError::AutoId(AutoIdError::Store(error)) => error.into(),
    }
}
