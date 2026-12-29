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

//! `pkg/meta/meta.go`: the catalog's key names, laid over [`crate::structure`].
//!
//! ```text
//! NextGlobalID     -> int64
//! SchemaVersionKey -> int64
//! DBs              -> { DB:<dbID>    -> DBInfo JSON }
//! DB:<dbID>        -> { Table:<tblID> -> TableInfo JSON
//!                       TID:<tblID>   -> int64 (row-ID allocator)
//!                       IID:<tblID>   -> int64 (auto_increment allocator)
//!                       TARID:<tblID> -> int64 (auto_random allocator)
//!                       SID:<seqID>   -> int64 (sequence value)
//!                       SequenceCycle:<seqID> -> int64 }
//! ```

use crate::error::{IntegerParseFailure, MetaError, Result};
use tidb_tablecodec::table_key::{encode_meta_key, encode_meta_key_prefix, META_PREFIX};

/// Go `mNextGlobalIDKey`. Holds the max *used* ID, not the next one.
pub const NEXT_GLOBAL_ID: &[u8] = b"NextGlobalID";
/// Go `mSchemaVersionKey`.
pub const SCHEMA_VERSION: &[u8] = b"SchemaVersionKey";
/// Go `mDBs`: the hash holding every `DBInfo`.
pub const DBS: &[u8] = b"DBs";
/// Go `mBootstrapKey`.
pub const BOOTSTRAP: &[u8] = b"BootstrapKey";
/// Go `mStarterBootstrapKey`.
pub const STARTER_BOOTSTRAP: &[u8] = b"StarterBootstrapKey";
/// Go `mPolicies`.
pub const POLICIES: &[u8] = b"Policies";
/// Go `mMaskingPolicies`.
pub const MASKING_POLICIES: &[u8] = b"MaskingPolicies";
/// Go `mResourceGroups`.
pub const RESOURCE_GROUPS: &[u8] = b"ResourceGroups";
/// Go `mAffinityTableGroups`.
pub const AFFINITY_TABLE_GROUPS: &[u8] = b"AffinityTableGroups";
/// Go `mPolicyGlobalID`.
pub const POLICY_GLOBAL_ID: &[u8] = b"PolicyGlobalID";
/// Go `mMaskingPolicyGlobalID`.
pub const MASKING_POLICY_GLOBAL_ID: &[u8] = b"MaskingPolicyGlobalID";
/// Go `mDDLTableVersion`.
pub const DDL_TABLE_VERSION: &[u8] = b"DDLTableVersion";
/// Go `mBootTableVersion`.
pub const BOOT_TABLE_VERSION: &[u8] = b"BootTableVersion";
/// Go `mBDRRole`.
pub const BDR_ROLE: &[u8] = b"BDRRole";
/// Go `mMetaDataLock`.
pub const METADATA_LOCK: &[u8] = b"metadataLock";
/// Go `mSchemaCacheSize`.
pub const SCHEMA_CACHE_SIZE: &[u8] = b"SchemaCacheSize";
/// Go `mRequestUnitStats`.
pub const REQUEST_UNIT_STATS: &[u8] = b"RequestUnitStats";
/// Go `mLegacyECDSASessionTokenDisabled`.
pub const LEGACY_ECDSA_SESSION_TOKEN_DISABLED: &[u8] = b"LegacyECDSASessionTokenDisabled";
/// Go `mIngestMaxBatchSplitRangesKey`.
pub const INGEST_MAX_BATCH_SPLIT_RANGES: &[u8] = b"IngestMaxBatchSplitRanges";
/// Go `mIngestMaxSplitRangesPerSecKey`.
pub const INGEST_MAX_SPLIT_RANGES_PER_SEC: &[u8] = b"IngestMaxSplitRangesPerSec";
/// Go `mIngestMaxInflightKey`.
pub const INGEST_MAX_INFLIGHT: &[u8] = b"IngestMaxInflight";
/// Go `mIngestMaxPerSecKey`.
pub const INGEST_MAX_PER_SEC: &[u8] = b"IngestMaxReqPerSec";
/// Go `mDXFScheduleTuneKey`.
pub const DXF_SCHEDULE_TUNE: &[u8] = b"DXFScheduleTune";
/// Go `mDDLJobHistoryKey`.
pub const DDL_JOB_HISTORY: &[u8] = b"DDLJobHistory";

/// Go `mDBPrefix`.
pub const DB_PREFIX: &str = "DB";
/// Go `mTablePrefix`.
pub const TABLE_PREFIX: &str = "Table";
/// Go `mSequencePrefix`.
pub const SEQUENCE_PREFIX: &str = "SID";
/// Go `mSeqCyclePrefix`.
pub const SEQUENCE_CYCLE_PREFIX: &str = "SequenceCycle";
/// Go `mTableIDPrefix`: the `_tidb_rowid` allocator.
pub const AUTO_TABLE_ID_PREFIX: &str = "TID";
/// Go `mIncIDPrefix`: the `auto_increment` allocator.
pub const AUTO_INCREMENT_ID_PREFIX: &str = "IID";
/// Go `mRandomIDPrefix`: the `auto_random` allocator.
pub const AUTO_RANDOM_ID_PREFIX: &str = "TARID";
/// Go `mSchemaDiffPrefix`.
pub const SCHEMA_DIFF_PREFIX: &str = "Diff";
/// Go `mPolicyPrefix`.
pub const POLICY_PREFIX: &str = "Policy";
/// Go `mMaskingPolicyPrefix`.
pub const MASKING_POLICY_PREFIX: &str = "MaskingPolicy";
/// Go `mResourceGroupPrefix`.
pub const RESOURCE_GROUP_PREFIX: &str = "RG";
/// Go `mAffinityTableGroupPrefix`.
pub const AFFINITY_TABLE_GROUP_PREFIX: &str = "ATG";

/// Go `fmt.Appendf(nil, "%s:%d", prefix, id)`: every meta hash field and every
/// ID-carrying meta key name shares this one shape.
#[must_use]
pub fn prefixed_id(prefix: &str, id: i64) -> Vec<u8> {
    format!("{prefix}:{id}").into_bytes()
}

fn parse_go_atoi(value: &[u8], traced: bool) -> Result<i64> {
    let (negative, digits) = match value.first() {
        Some(b'-') => (true, &value[1..]),
        Some(b'+') => (false, &value[1..]),
        _ => (false, value),
    };
    let error = |failure, partial| MetaError::InvalidFieldInteger {
        value: value.to_vec(),
        partial,
        failure,
        traced,
    };
    let syntax_error = || error(IntegerParseFailure::Syntax, 0);
    let range_error = || {
        error(
            IntegerParseFailure::Range,
            if negative { i64::MIN } else { i64::MAX },
        )
    };
    if digits.is_empty() {
        return Err(syntax_error());
    }

    // Any 19 decimal digits fit in u64. Go's ParseInt checks the signed
    // limit after parsing the unsigned magnitude, and stops at unsigned
    // overflow even when there are more bytes after the overflowing digit.
    let (initial, rest) = digits.split_at(digits.len().min(19));
    let mut magnitude = 0_u64;
    for &byte in initial {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return Err(syntax_error());
        }
        magnitude = magnitude * 10 + u64::from(digit);
    }
    for &byte in rest {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return Err(syntax_error());
        }
        magnitude = magnitude
            .checked_mul(10)
            .and_then(|value| value.checked_add(u64::from(digit)))
            .ok_or_else(range_error)?;
    }

    let limit = i64::MAX as u64 + u64::from(negative);
    if magnitude > limit {
        return Err(range_error());
    }
    let magnitude = magnitude as i64;
    Ok(if negative { magnitude.wrapping_neg() } else { magnitude })
}

fn parse_source_key(
    prefix: &str,
    field: &[u8],
    prefix_message: &'static str,
    table_uses_loose_prefix: bool,
    traced: bool,
) -> Result<i64> {
    let Some(suffix) = field.strip_prefix(prefix.as_bytes()) else {
        return Err(MetaError::InvalidFieldPrefix(prefix_message));
    };
    let suffix = match suffix.strip_prefix(b":") {
        Some(suffix) => suffix,
        None if table_uses_loose_prefix => field,
        None => return Err(MetaError::InvalidFieldPrefix(prefix_message)),
    };
    parse_go_atoi(suffix, traced)
}

/// Go `IsDBkey` and friends: whether `field` carries this prefix.
#[must_use]
pub fn has_prefix(prefix: &str, field: &[u8]) -> bool {
    field.starts_with(prefix.as_bytes()) && field.get(prefix.len()) == Some(&b':')
}

/// Go `DBkey`.
pub fn db_key(db_id: i64) -> Vec<u8> {
    prefixed_id(DB_PREFIX, db_id)
}

/// Go `ParseDBKey`.
pub fn parse_db_key(field: &[u8]) -> Result<i64> {
    parse_source_key(DB_PREFIX, field, "fail to parse dbKey", false, true)
}

/// Go `IsDBkey`.
pub fn is_db_key(field: &[u8]) -> bool {
    has_prefix(DB_PREFIX, field)
}

/// Go `TableKey`.
pub fn table_key(table_id: i64) -> Vec<u8> {
    prefixed_id(TABLE_PREFIX, table_id)
}

/// Go `ParseTableKey`.
pub fn parse_table_key(field: &[u8]) -> Result<i64> {
    parse_source_key(TABLE_PREFIX, field, "fail to parse tableKey", true, true)
}

/// Go `IsTableKey`.
pub fn is_table_key(field: &[u8]) -> bool {
    has_prefix(TABLE_PREFIX, field)
}

/// Go `AutoTableIDKey`.
pub fn auto_table_id_key(table_id: i64) -> Vec<u8> {
    prefixed_id(AUTO_TABLE_ID_PREFIX, table_id)
}

/// Go `ParseAutoTableIDKey`.
pub fn parse_auto_table_id_key(field: &[u8]) -> Result<i64> {
    parse_source_key(
        AUTO_TABLE_ID_PREFIX,
        field,
        "fail to parse autoTableKey",
        false,
        false,
    )
}

/// Go `IsAutoTableIDKey`.
pub fn is_auto_table_id_key(field: &[u8]) -> bool {
    has_prefix(AUTO_TABLE_ID_PREFIX, field)
}

/// Go `AutoIncrementIDKey`.
pub fn auto_increment_id_key(table_id: i64) -> Vec<u8> {
    prefixed_id(AUTO_INCREMENT_ID_PREFIX, table_id)
}

/// Go `ParseAutoIncrementIDKey`.
pub fn parse_auto_increment_id_key(field: &[u8]) -> Result<i64> {
    parse_source_key(
        AUTO_INCREMENT_ID_PREFIX,
        field,
        "fail to parse autoIncrementKey",
        false,
        false,
    )
}

/// Go `IsAutoIncrementIDKey`.
pub fn is_auto_increment_id_key(field: &[u8]) -> bool {
    has_prefix(AUTO_INCREMENT_ID_PREFIX, field)
}

/// Go `AutoRandomTableIDKey`.
pub fn auto_random_table_id_key(table_id: i64) -> Vec<u8> {
    prefixed_id(AUTO_RANDOM_ID_PREFIX, table_id)
}

/// Go `ParseAutoRandomTableIDKey`.
pub fn parse_auto_random_table_id_key(field: &[u8]) -> Result<i64> {
    parse_source_key(
        AUTO_RANDOM_ID_PREFIX,
        field,
        "fail to parse AutoRandomTableIDKey",
        false,
        false,
    )
}

/// Go `IsAutoRandomTableIDKey`.
pub fn is_auto_random_table_id_key(field: &[u8]) -> bool {
    has_prefix(AUTO_RANDOM_ID_PREFIX, field)
}

/// Go `SequenceKey`.
pub fn sequence_key(sequence_id: i64) -> Vec<u8> {
    prefixed_id(SEQUENCE_PREFIX, sequence_id)
}

/// Go `ParseSequenceKey`.
pub fn parse_sequence_key(field: &[u8]) -> Result<i64> {
    parse_source_key(
        SEQUENCE_PREFIX,
        field,
        "fail to parse sequence key",
        false,
        true,
    )
}

/// Go `IsSequenceKey`.
pub fn is_sequence_key(field: &[u8]) -> bool {
    has_prefix(SEQUENCE_PREFIX, field)
}

/// Go `Mutator.sequenceCycleKey`.
pub fn sequence_cycle_key(sequence_id: i64) -> Vec<u8> {
    prefixed_id(SEQUENCE_CYCLE_PREFIX, sequence_id)
}

/// Go `Mutator.schemaDiffKey`.
pub fn schema_diff_key(schema_version: i64) -> Vec<u8> {
    prefixed_id(SCHEMA_DIFF_PREFIX, schema_version)
}

/// Go `Mutator.policyKey`.
pub fn policy_key(policy_id: i64) -> Vec<u8> {
    prefixed_id(POLICY_PREFIX, policy_id)
}

/// Go `Mutator.maskingPolicyKey`.
pub fn masking_policy_key(policy_id: i64) -> Vec<u8> {
    prefixed_id(MASKING_POLICY_PREFIX, policy_id)
}

/// Go `Mutator.resourceGroupKey`.
pub fn resource_group_key(group_id: i64) -> Vec<u8> {
    prefixed_id(RESOURCE_GROUP_PREFIX, group_id)
}

/// Go `affinityTableGroupKey`.
pub fn affinity_table_group_key(group_id: i64) -> Vec<u8> {
    prefixed_id(AFFINITY_TABLE_GROUP_PREFIX, group_id)
}

/// Go `Mutator.jobIDKey`: signed ID reinterpreted as big-endian uint64.
pub fn job_id_key(job_id: i64) -> [u8; 8] {
    (job_id as u64).to_be_bytes()
}

/// Go test-only `DDLJobHistoryKey`.
pub fn ddl_job_history_kv_key(job_id: i64) -> Vec<u8> {
    encode_meta_key(DDL_JOB_HISTORY, &job_id_key(job_id))
}

/// The raw KV key holding `NextGlobalID`. Go `Mutator.GlobalIDKey`.
#[must_use]
pub fn next_global_id_kv_key() -> Vec<u8> {
    tidb_structure::encode_string_data_key(META_PREFIX, NEXT_GLOBAL_ID)
}

/// The raw KV key holding the last placement-policy id handed out (Go
/// `mPolicyGlobalID`, its own sequence apart from the global ids).
#[must_use]
pub fn policy_global_id_kv_key() -> Vec<u8> {
    tidb_structure::encode_string_data_key(META_PREFIX, POLICY_GLOBAL_ID)
}

/// The raw KV key holding the global schema version.
#[must_use]
pub fn schema_version_kv_key() -> Vec<u8> {
    tidb_structure::encode_string_data_key(META_PREFIX, SCHEMA_VERSION)
}

/// The raw KV key holding the bootstrap version. Go `Mutator.GetBootstrapVersion`.
#[must_use]
pub fn bootstrap_kv_key() -> Vec<u8> {
    tidb_structure::encode_string_data_key(META_PREFIX, BOOTSTRAP)
}

/// The raw KV key holding the metadata-lock switch. Go `Mutator.GetMetadataLock`
/// / `SetMetadataLock` read and write `"1"`/`"0"` at this key.
#[must_use]
pub fn metadata_lock_kv_key() -> Vec<u8> {
    tidb_structure::encode_string_data_key(META_PREFIX, METADATA_LOCK)
}

/// The raw KV key holding the starter bootstrap version. Go
/// `Mutator.GetStarterBootstrapVersion`.
#[must_use]
pub fn starter_bootstrap_kv_key() -> Vec<u8> {
    tidb_structure::encode_string_data_key(META_PREFIX, STARTER_BOOTSTRAP)
}

/// The raw KV key holding Go `Mutator.GetBDRRole`.
#[must_use]
pub fn bdr_role_kv_key() -> Vec<u8> {
    tidb_structure::encode_string_data_key(META_PREFIX, BDR_ROLE)
}

/// The raw KV key holding the DDL-table version. Go
/// `Mutator.GetDDLTableVersion`, which stores it as a plain string value, not
/// a field of any hash.
#[must_use]
pub fn ddl_table_version_kv_key() -> Vec<u8> {
    tidb_structure::encode_string_data_key(META_PREFIX, DDL_TABLE_VERSION)
}

/// The raw KV key holding one schema diff. Go `Mutator.EncodeSchemaDiffKey`.
#[must_use]
pub fn schema_diff_kv_key(schema_version: i64) -> Vec<u8> {
    tidb_structure::encode_string_data_key(META_PREFIX, &schema_diff_key(schema_version))
}

/// The raw KV key holding one database's `DBInfo`. Go `Mutator.GetDatabase`.
#[must_use]
pub fn database_kv_key(db_id: i64) -> Vec<u8> {
    encode_meta_key(DBS, &db_key(db_id))
}

/// The scan prefix covering every database. Go `Mutator.ListDatabases`.
#[must_use]
pub fn databases_kv_prefix() -> Vec<u8> {
    encode_meta_key_prefix(DBS)
}

/// The raw KV key holding one table's `TableInfo`. Go `Mutator.GetTable`.
#[must_use]
pub fn table_kv_key(db_id: i64, table_id: i64) -> Vec<u8> {
    encode_meta_key(&db_key(db_id), &table_key(table_id))
}

/// The scan prefix covering one database's whole hash: table metadata *and*
/// its allocator fields. Go `Mutator.GetMetasByDBID`, which filters by field
/// prefix afterwards.
#[must_use]
pub fn database_metas_kv_prefix(db_id: i64) -> Vec<u8> {
    encode_meta_key_prefix(&db_key(db_id))
}

/// The raw KV key holding one table's `_tidb_rowid` allocator value.
#[must_use]
pub fn auto_table_id_kv_key(db_id: i64, table_id: i64) -> Vec<u8> {
    encode_meta_key(&db_key(db_id), &auto_table_id_key(table_id))
}

/// The raw KV key holding one table's `auto_increment` allocator value.
#[must_use]
pub fn auto_increment_id_kv_key(db_id: i64, table_id: i64) -> Vec<u8> {
    encode_meta_key(&db_key(db_id), &auto_increment_id_key(table_id))
}

/// The raw KV key holding one table's `auto_random` allocator value.
#[must_use]
pub fn auto_random_table_id_kv_key(db_id: i64, table_id: i64) -> Vec<u8> {
    encode_meta_key(&db_key(db_id), &auto_random_table_id_key(table_id))
}

/// The raw KV key holding one placement policy. Go `Mutator.GetPolicy`.
#[must_use]
pub fn policy_kv_key(policy_id: i64) -> Vec<u8> {
    encode_meta_key(POLICIES, &policy_key(policy_id))
}

/// The scan prefix covering every placement policy.
#[must_use]
pub fn policies_kv_prefix() -> Vec<u8> {
    encode_meta_key_prefix(POLICIES)
}

/// The raw KV key holding one resource group.
#[must_use]
pub fn resource_group_kv_key(group_id: i64) -> Vec<u8> {
    encode_meta_key(RESOURCE_GROUPS, &resource_group_key(group_id))
}

/// The raw KV key holding one affinity table group.
#[must_use]
pub fn affinity_table_group_kv_key(group_id: i64) -> Vec<u8> {
    encode_meta_key(AFFINITY_TABLE_GROUPS, &affinity_table_group_key(group_id))
}

