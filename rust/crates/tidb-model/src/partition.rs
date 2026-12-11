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

//! `PartitionInfo` and friends from `pkg/meta/model/table.go`.
//!
//! Go's 64-bit layout constants are carried explicitly for memory accounting;
//! persisted receiver semantics and DDL transition rules are implemented here.

use std::collections::BTreeMap;

use serde::{Serialize, Serializer};
use tidb_ast::{CiString, PartitionType};

use crate::action_type::ActionType;
use crate::engine_attribute::{shared_storage_class_string, StorageClassTransitRule};
use crate::go_runtime::GoShared;
use crate::placement::PolicyRefInfo;
use crate::schema_state::SchemaState;
use crate::serde_helpers::{
    go_json_field_matches, ignore_unknown, impl_go_json_deserialize, impl_go_json_merge_object,
    FatalSeed, NullNoopSeed, OptionSharedMergeSeed, SharedCiStringSliceSeed, SharedStringSliceSeed,
    ValueMergeSeed,
};
use crate::serde_shared_slices::{
    SharedIntBoolMapSeed, SharedNestedStringSliceSeed, SharedObjectSliceSeed, SharedScalarSliceSeed,
};
use tidb_goruntime::go_runtime::GoSharedSlice;
use tidb_goruntime::go_runtime::{go_64_slice_decode_capacity, GoSliceElementLayout};

/// Go marshals `ast.PartitionType` (an `int`) and `ActionType` (a `byte`) as
/// plain JSON numbers: neither has a `MarshalJSON`. These adapters reproduce
/// that, since neither Rust type carries serde impls of its own here.
mod partition_type_json {
    use serde::{Serialize, Serializer};
    use tidb_ast::PartitionType;

    /// The raw integer is carried through unchanged. Collapsing an unnamed
    /// value to `NONE` would relabel a partitioned table "not partitioned"
    /// while its `definitions` and `num` stay populated.
    pub fn serialize<S: Serializer>(t: &PartitionType, s: S) -> Result<S::Ok, S::Error> {
        t.0.serialize(s)
    }

    /// Go `omitempty` on a `PartitionType`: the zero value is `PartitionTypeNone`.
    pub fn is_none(t: &PartitionType) -> bool {
        t.0 == 0
    }
}

/// `ActionType` as the JSON number Go writes for its underlying `byte`.
mod action_type_json {
    use serde::{Serialize, Serializer};

    use crate::action_type::ActionType;

    pub fn serialize<S: Serializer>(a: &ActionType, s: S) -> Result<S::Ok, S::Error> {
        a.0.serialize(s)
    }

    /// Go `omitempty` on an `ActionType`: the zero value is `ActionNone`.
    pub fn is_none(a: &ActionType) -> bool {
        a.0 == 0
    }
}

/// Go `PartitionState`: the online-DDL state of one partition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct PartitionState {
    /// The partition ID.
    #[serde(rename = "id", default)]
    pub id: i64,
    /// The online-DDL state.
    #[serde(rename = "state", default)]
    pub state: SchemaState,
}

impl_go_json_merge_object!(PartitionState, destination, map, key, {
    if go_json_field_matches(&key, "id") {
        map.next_value_seed(NullNoopSeed(&mut destination.id))?;
    } else if go_json_field_matches(&key, "state") {
        map.next_value_seed(NullNoopSeed(&mut destination.state))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});
impl_go_json_deserialize!(PartitionState);

/// Go `UpdateIndexInfo`: an index touched by a partition DDL.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct UpdateIndexInfo {
    /// The index name.
    #[serde(rename = "index_name", default)]
    pub index_name: String,
    /// Whether it is a global index.
    #[serde(rename = "global", default)]
    pub global: bool,
}

impl_go_json_merge_object!(UpdateIndexInfo, destination, map, key, {
    if go_json_field_matches(&key, "index_name") {
        map.next_value_seed(NullNoopSeed(&mut destination.index_name))?;
    } else if go_json_field_matches(&key, "global") {
        map.next_value_seed(NullNoopSeed(&mut destination.global))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});
impl_go_json_deserialize!(UpdateIndexInfo);

// Keep the ID and name together at the front for partition lookups.
/// Go `PartitionDefinition`: one partition's definition.
#[repr(C)]
#[derive(Clone, Debug, Default, Serialize)]
pub struct PartitionDefinition {
    /// The partition ID.
    #[serde(rename = "id", default)]
    pub id: i64,
    /// The partition name.
    #[serde(rename = "name", default)]
    pub name: CiString,
    /// RANGE partition upper bounds.
    #[serde(rename = "less_than", default)]
    pub less_than: GoSharedSlice<String>,
    /// LIST partition value sets.
    #[serde(rename = "in_values", default)]
    pub in_values: GoSharedSlice<GoSharedSlice<String>>,
    /// The placement policy reference.
    #[serde(rename = "policy_ref_info", default)]
    pub placement_policy_ref: Option<GoShared<PolicyRefInfo>>,
    /// The partition comment.
    #[serde(
        rename = "comment",
        default,
        skip_serializing_if = "crate::serde_helpers::is_empty_str"
    )]
    pub comment: String,
    /// The storage-class tier.
    #[serde(
        rename = "storage_class_tier",
        default,
        skip_serializing_if = "crate::serde_helpers::is_empty_str"
    )]
    pub storage_class_tier: String,
    /// The storage-class transitions.
    #[serde(
        rename = "storage_class_transitions",
        default,
        skip_serializing_if = "GoSharedSlice::is_empty"
    )]
    pub storage_class_transitions: GoSharedSlice<StorageClassTransitRule>,
}

impl_go_json_merge_object!(PartitionDefinition, destination, map, key, {
    if go_json_field_matches(&key, "id") {
        map.next_value_seed(NullNoopSeed(&mut destination.id))?;
    } else if go_json_field_matches(&key, "name") {
        map.next_value_seed(FatalSeed(ValueMergeSeed(&mut destination.name)))?;
    } else if go_json_field_matches(&key, "less_than") {
        map.next_value_seed(SharedStringSliceSeed(&mut destination.less_than))?;
    } else if go_json_field_matches(&key, "in_values") {
        map.next_value_seed(SharedNestedStringSliceSeed(&mut destination.in_values))?;
    } else if go_json_field_matches(&key, "policy_ref_info") {
        map.next_value_seed(OptionSharedMergeSeed(&mut destination.placement_policy_ref))?;
    } else if go_json_field_matches(&key, "comment") {
        map.next_value_seed(NullNoopSeed(&mut destination.comment))?;
    } else if go_json_field_matches(&key, "storage_class_tier") {
        map.next_value_seed(NullNoopSeed(&mut destination.storage_class_tier))?;
    } else if go_json_field_matches(&key, "storage_class_transitions") {
        map.next_value_seed(SharedObjectSliceSeed::new(
            &mut destination.storage_class_transitions,
            32,
            GoSliceElementLayout::PointerBearing,
        ))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});
impl_go_json_deserialize!(PartitionDefinition);

impl PartitionDefinition {
    /// Go `json.Unmarshal` into an existing `*PartitionDefinition`, including
    /// whole-input syntax preflight and ordered partial receiver mutation.
    pub fn decode(&mut self, bytes: &[u8]) -> Result<(), serde_json::Error> {
        use crate::serde_helpers::GoJsonMerge;

        let raw: &serde_json::value::RawValue = serde_json::from_slice(bytes)?;
        if raw.get() == "null" {
            return Ok(());
        }
        let mut deserializer = serde_json::Deserializer::from_str(raw.get());
        self.go_json_merge(&mut deserializer)
            .map_err(crate::serde_helpers::normalize_fatal_json_error)?;
        deserializer.end()
    }

    /// Go `PartitionDefinition.Clone`: `LessThan` and storage transitions use
    /// `slices.Clone`; `InValues` and the policy pointer remain shallow.
    #[must_use]
    pub fn clone_like_go(&self) -> Self {
        Self {
            id: self.id,
            name: self.name.clone(),
            less_than: self
                .less_than
                .slices_clone(16, GoSliceElementLayout::PointerBearing),
            in_values: self.in_values.clone(),
            placement_policy_ref: self.placement_policy_ref.clone(),
            comment: self.comment.clone(),
            storage_class_tier: self.storage_class_tier.clone(),
            storage_class_transitions: self
                .storage_class_transitions
                .slices_clone(32, GoSliceElementLayout::PointerBearing),
        }
    }
    /// Nil-receiver-capable Go clone call boundary. The source method
    /// dereferences its receiver before returning a value, so nil panics.
    #[must_use]
    pub fn clone_pointer(definition: Option<&Self>) -> Self {
        definition
            .expect("nil *PartitionDefinition")
            .clone_like_go()
    }

    /// Go `MemoryUsage` on a non-nil partition definition.
    ///
    /// The constants are the owning Go source's 64-bit `unsafe.Sizeof`
    /// results: `PartitionState` is 16 bytes, a string header is 16 bytes,
    /// and `PolicyRefInfo.ID` is 8 bytes. String payloads use byte length.
    #[must_use]
    #[inline]
    pub fn memory_usage(&self) -> i64 {
        const GO_PARTITION_STATE_SIZE: i64 = 16;
        const GO_CI_STRING_HEADERS_SIZE: i64 = 32;
        const GO_POLICY_ID_SIZE: i64 = 8;

        let ci_string_usage = |value: &CiString| {
            GO_CI_STRING_HEADERS_SIZE
                + i64::try_from(value.original().len() + value.lowercase().len())
                    .expect("CiString byte length exceeds Go int64")
        };
        let mut sum = GO_PARTITION_STATE_SIZE + ci_string_usage(&self.name);
        if let Some(policy) = &self.placement_policy_ref {
            let policy = policy.read();
            sum += GO_POLICY_ID_SIZE + ci_string_usage(&policy.name);
        }
        #[inline]
        fn string_bytes(values: &GoSharedSlice<String>) -> i64 {
            values.with_visible(|values| values.iter().map(String::len).sum::<usize>() as i64)
        }

        if !self.less_than.is_empty() {
            sum += string_bytes(&self.less_than);
        }
        if !self.in_values.is_empty() {
            sum += self
                .in_values
                .with_visible(|tuples| tuples.iter().map(string_bytes).sum::<i64>());
        }
        sum
    }

    /// Nil-receiver-capable Go `(*PartitionDefinition).MemoryUsage` boundary.
    /// The source method explicitly returns zero before dereferencing a nil
    /// receiver.
    #[must_use]
    pub fn memory_usage_pointer(definition: Option<&Self>) -> i64 {
        definition.map_or(0, Self::memory_usage)
    }

    /// Go `StorageClassString`: the JSON string describing the storage class.
    #[must_use]
    pub fn storage_class_string(&self) -> String {
        shared_storage_class_string(&self.storage_class_tier, &self.storage_class_transitions)
    }
}

fn shared_int_bool_map_is_empty(value: &Option<GoShared<BTreeMap<i64, bool>>>) -> bool {
    value.as_ref().is_none_or(|map| map.read().is_empty())
}

fn serialize_shared_int_bool_map<S>(
    value: &Option<GoShared<BTreeMap<i64, bool>>>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match value {
        None => serializer.serialize_none(),
        Some(value) => crate::serde_helpers::go_int_key_map(&value.read(), serializer),
    }
}

/// Go `PartitionInfo`: a table's partitioning metadata.
#[derive(Clone, Debug, Default, Serialize)]
pub struct PartitionInfo {
    /// The partition method.
    #[serde(
        rename = "type",
        default,
        serialize_with = "partition_type_json::serialize"
    )]
    pub partition_type: PartitionType,
    /// The partition expression.
    #[serde(rename = "expr", default)]
    pub expr: String,
    /// The partition columns.
    #[serde(rename = "columns", default)]
    pub columns: GoSharedSlice<CiString>,
    /// Whether partitioning is enabled.
    #[serde(rename = "enable", default)]
    pub enable: bool,
    /// Whether the column list is empty.
    #[serde(rename = "is_empty_columns", default)]
    pub is_empty_columns: bool,
    /// The partition definitions.
    #[serde(rename = "definitions", default)]
    pub definitions: GoSharedSlice<PartitionDefinition>,
    /// Definitions being added.
    #[serde(rename = "adding_definitions", default)]
    pub adding_definitions: GoSharedSlice<PartitionDefinition>,
    /// Definitions being dropped.
    #[serde(rename = "dropping_definitions", default)]
    pub dropping_definitions: GoSharedSlice<PartitionDefinition>,
    /// New partition IDs from a reorg.
    #[serde(
        rename = "new_partition_ids",
        default,
        skip_serializing_if = "GoSharedSlice::is_empty"
    )]
    pub new_partition_ids: GoSharedSlice<i64>,
    /// The original partition-ID order.
    #[serde(
        rename = "original_partition_ids_order",
        default,
        skip_serializing_if = "GoSharedSlice::is_empty"
    )]
    pub original_partition_ids_order: GoSharedSlice<i64>,
    /// Per-partition online-DDL states.
    #[serde(rename = "states", default)]
    pub states: GoSharedSlice<PartitionState>,
    /// The partition count.
    #[serde(rename = "num", default)]
    pub num: u64,
    /// The in-progress DDL action.
    #[serde(
        rename = "ddl_action",
        default,
        serialize_with = "action_type_json::serialize",
        skip_serializing_if = "action_type_json::is_none"
    )]
    pub ddl_action: ActionType,
    /// The in-progress DDL state.
    #[serde(rename = "ddl_state", default)]
    pub ddl_state: SchemaState,
    /// The new table ID during a reorg.
    #[serde(
        rename = "new_table_id",
        default,
        skip_serializing_if = "crate::serde_helpers::is_zero_i64"
    )]
    pub new_table_id: i64,
    /// The in-progress DDL partition type.
    #[serde(
        rename = "ddl_type",
        default,
        serialize_with = "partition_type_json::serialize",
        skip_serializing_if = "partition_type_json::is_none"
    )]
    pub ddl_type: PartitionType,
    /// The in-progress DDL expression.
    #[serde(
        rename = "ddl_expr",
        default,
        skip_serializing_if = "crate::serde_helpers::is_empty_str"
    )]
    pub ddl_expr: String,
    /// The in-progress DDL columns.
    #[serde(
        rename = "ddl_columns",
        default,
        skip_serializing_if = "GoSharedSlice::is_empty"
    )]
    pub ddl_columns: GoSharedSlice<CiString>,
    /// The indexes updated by the in-progress DDL.
    #[serde(
        rename = "ddl_update_indexes",
        default,
        skip_serializing_if = "GoSharedSlice::is_empty"
    )]
    pub ddl_update_indexes: GoSharedSlice<UpdateIndexInfo>,
    /// The indexes changed by the in-progress DDL.
    ///
    /// Go writes a `map[int64]bool` with the keys formatted as JSON strings and
    /// sorted by that string form, which `go_int_key_map` reproduces.
    #[serde(
        rename = "ddl_changed_index",
        default,
        skip_serializing_if = "shared_int_bool_map_is_empty",
        serialize_with = "serialize_shared_int_bool_map"
    )]
    pub ddl_changed_index: Option<GoShared<BTreeMap<i64, bool>>>,
}

impl_go_json_merge_object!(PartitionInfo, destination, map, key, {
    if go_json_field_matches(&key, "type") {
        map.next_value_seed(NullNoopSeed(&mut destination.partition_type.0))?;
    } else if go_json_field_matches(&key, "expr") {
        map.next_value_seed(NullNoopSeed(&mut destination.expr))?;
    } else if go_json_field_matches(&key, "columns") {
        map.next_value_seed(SharedCiStringSliceSeed(&mut destination.columns))?;
    } else if go_json_field_matches(&key, "enable") {
        map.next_value_seed(NullNoopSeed(&mut destination.enable))?;
    } else if go_json_field_matches(&key, "is_empty_columns") {
        map.next_value_seed(NullNoopSeed(&mut destination.is_empty_columns))?;
    } else if go_json_field_matches(&key, "definitions") {
        map.next_value_seed(SharedObjectSliceSeed::new(
            &mut destination.definitions,
            152,
            GoSliceElementLayout::PointerBearing,
        ))?;
    } else if go_json_field_matches(&key, "adding_definitions") {
        map.next_value_seed(SharedObjectSliceSeed::new(
            &mut destination.adding_definitions,
            152,
            GoSliceElementLayout::PointerBearing,
        ))?;
    } else if go_json_field_matches(&key, "dropping_definitions") {
        map.next_value_seed(SharedObjectSliceSeed::new(
            &mut destination.dropping_definitions,
            152,
            GoSliceElementLayout::PointerBearing,
        ))?;
    } else if go_json_field_matches(&key, "new_partition_ids") {
        map.next_value_seed(SharedScalarSliceSeed::new(
            &mut destination.new_partition_ids,
            8,
            GoSliceElementLayout::NoPointers,
        ))?;
    } else if go_json_field_matches(&key, "original_partition_ids_order") {
        map.next_value_seed(SharedScalarSliceSeed::new(
            &mut destination.original_partition_ids_order,
            8,
            GoSliceElementLayout::NoPointers,
        ))?;
    } else if go_json_field_matches(&key, "states") {
        map.next_value_seed(SharedObjectSliceSeed::new(
            &mut destination.states,
            16,
            GoSliceElementLayout::NoPointers,
        ))?;
    } else if go_json_field_matches(&key, "num") {
        map.next_value_seed(NullNoopSeed(&mut destination.num))?;
    } else if go_json_field_matches(&key, "ddl_action") {
        map.next_value_seed(NullNoopSeed(&mut destination.ddl_action.0))?;
    } else if go_json_field_matches(&key, "ddl_state") {
        map.next_value_seed(NullNoopSeed(&mut destination.ddl_state))?;
    } else if go_json_field_matches(&key, "new_table_id") {
        map.next_value_seed(NullNoopSeed(&mut destination.new_table_id))?;
    } else if go_json_field_matches(&key, "ddl_type") {
        map.next_value_seed(NullNoopSeed(&mut destination.ddl_type.0))?;
    } else if go_json_field_matches(&key, "ddl_expr") {
        map.next_value_seed(NullNoopSeed(&mut destination.ddl_expr))?;
    } else if go_json_field_matches(&key, "ddl_columns") {
        map.next_value_seed(SharedCiStringSliceSeed(&mut destination.ddl_columns))?;
    } else if go_json_field_matches(&key, "ddl_update_indexes") {
        map.next_value_seed(SharedObjectSliceSeed::new(
            &mut destination.ddl_update_indexes,
            24,
            GoSliceElementLayout::PointerBearing,
        ))?;
    } else if go_json_field_matches(&key, "ddl_changed_index") {
        map.next_value_seed(SharedIntBoolMapSeed(&mut destination.ddl_changed_index))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});
impl_go_json_deserialize!(PartitionInfo);

fn partition_state_index(states: &[PartitionState], id: i64) -> Option<usize> {
    // Check four IDs together, then find the first matching state in the group.
    let (groups, tail) = states.as_chunks::<4>();
    for (i, group) in groups.iter().enumerate() {
        if group
            .iter()
            .fold(false, |found, state| found | (state.id == id))
        {
            return group
                .iter()
                .position(|state| state.id == id)
                .map(|j| 4 * i + j);
        }
    }
    tail.iter()
        .position(|s| s.id == id)
        .map(|j| groups.len() * 4 + j)
}

/// Finds the first definition matching an already lower-case catalog key.
#[must_use]
pub fn partition_name_position(definitions: &[PartitionDefinition], name: &str) -> Option<usize> {
    find_partition_name(definitions.iter(), name)
}

/// Finds the last definition matching an already lower-case catalog key.
#[must_use]
pub fn partition_name_rposition(definitions: &[PartitionDefinition], name: &str) -> Option<usize> {
    find_partition_name(definitions.iter().rev(), name).map(|index| definitions.len() - 1 - index)
}

fn find_partition_name<'a>(
    mut definitions: impl Iterator<Item = &'a PartitionDefinition>,
    name: &str,
) -> Option<usize> {
    // The leading and trailing fixed-width chunks cover the entire identifier.
    // Checking the trailing word first also suits numbered partition names.
    fn short<'a, const N: usize>(
        mut definitions: impl Iterator<Item = &'a PartitionDefinition>,
        key: &[u8],
    ) -> Option<usize> {
        let first = key.first_chunk::<N>();
        let last = key.last_chunk::<N>();
        definitions.position(|d| {
            let bytes = d.name.lowercase().as_bytes();
            bytes.len() == key.len()
                && bytes.last_chunk::<N>() == last
                && bytes.first_chunk::<N>() == first
        })
    }
    let key = name.as_bytes();
    match key.len() {
        1 => short::<1>(definitions, key),
        2..=3 => short::<2>(definitions, key),
        4..=7 => short::<4>(definitions, key),
        8..=16 => short::<8>(definitions, key),
        17..=32 => short::<16>(definitions, key),
        _ => definitions.position(|d| d.name.lowercase() == name),
    }
}

impl PartitionInfo {
    /// Go `json.Unmarshal` into an existing `*PartitionInfo`, retaining shared
    /// slice/map aliases and applying later fields after recoverable errors.
    pub fn decode(&mut self, bytes: &[u8]) -> Result<(), serde_json::Error> {
        use crate::serde_helpers::GoJsonMerge;

        let raw: &serde_json::value::RawValue = serde_json::from_slice(bytes)?;
        if raw.get() == "null" {
            return Ok(());
        }
        let mut deserializer = serde_json::Deserializer::from_str(raw.get());
        self.go_json_merge(&mut deserializer)
            .map_err(crate::serde_helpers::normalize_fatal_json_error)?;
        deserializer.end()
    }

    /// Go `PartitionInfo.Clone`: Columns uses `slices.Clone`; definition
    /// containers are always freshly `make`d and element-cloned; all other
    /// slice/map headers deliberately remain shallow aliases.
    #[must_use]
    pub fn clone_like_go(&self) -> Self {
        let clone_definitions = |source: &GoSharedSlice<PartitionDefinition>| {
            GoSharedSlice::from_vec(source.map_visible(PartitionDefinition::clone_like_go))
        };
        Self {
            partition_type: self.partition_type,
            expr: self.expr.clone(),
            columns: self
                .columns
                .slices_clone(32, GoSliceElementLayout::PointerBearing),
            enable: self.enable,
            is_empty_columns: self.is_empty_columns,
            definitions: clone_definitions(&self.definitions),
            adding_definitions: clone_definitions(&self.adding_definitions),
            dropping_definitions: clone_definitions(&self.dropping_definitions),
            new_partition_ids: self.new_partition_ids.clone(),
            original_partition_ids_order: self.original_partition_ids_order.clone(),
            states: self.states.clone(),
            num: self.num,
            ddl_action: self.ddl_action,
            ddl_state: self.ddl_state,
            new_table_id: self.new_table_id,
            ddl_type: self.ddl_type,
            ddl_expr: self.ddl_expr.clone(),
            ddl_columns: self.ddl_columns.clone(),
            ddl_update_indexes: self.ddl_update_indexes.clone(),
            ddl_changed_index: self.ddl_changed_index.clone(),
        }
    }
    /// Nil-receiver-capable Go clone call boundary.
    #[must_use]
    pub fn clone_pointer(partition: Option<&Self>) -> GoShared<Self> {
        GoShared::new(partition.expect("nil *PartitionInfo").clone_like_go())
    }

    /// Go `GetNameByID`: the (original-case) name of the partition with `id`.
    #[must_use]
    pub fn get_name_by_id(&self, id: i64) -> String {
        if self.definitions.is_empty() {
            return String::new();
        }
        self.definitions.with_visible(|definitions| {
            definitions
                .iter()
                .find(|d| d.id == id)
                .map_or_else(String::new, |d| d.name.original().to_owned())
        })
    }

    /// Go `GetStateByID`: the state of partition `id` (default `StatePublic`).
    #[must_use]
    pub fn get_state_by_id(&self, id: i64) -> SchemaState {
        if self.states.is_empty() {
            return SchemaState::PUBLIC;
        }
        self.states.with_visible(|states| {
            partition_state_index(states, id)
                .map_or(SchemaState::PUBLIC, |index| states[index].state)
        })
    }

    /// Go `SetStateByID`: set (or insert) the state of partition `id`.
    pub fn set_state_by_id(&mut self, id: i64, state: SchemaState) {
        if let Some(index) = self
            .states
            .with_visible(|states| partition_state_index(states, id))
        {
            self.states.set(index, PartitionState { id, state });
            return;
        }
        self.states.push_go(
            PartitionState { id, state },
            16,
            GoSliceElementLayout::NoPointers,
        );
    }

    /// Go `GCPartitionStates`: drop states with no matching definition.
    #[inline]
    pub fn gc_partition_states(&mut self) {
        if !self.states.is_empty() {
            self.states = self.retained_partition_states();
        }
    }

    fn retained_partition_states(&self) -> GoSharedSlice<PartitionState> {
        let count = self.definitions.len();
        let mut kept = Vec::with_capacity(count);
        const DIRECT_LIMIT: usize = 8;
        if count == 0 {
            return GoSharedSlice::from_vec(kept);
        }
        if self.states.len() <= DIRECT_LIMIT {
            // A short list can probe definitions directly, without constructing an ID index.
            self.states
                .with_visible(|states| kept.extend_from_slice(states));
            self.definitions.with_visible(|definitions| {
                kept.retain(|state| definitions.iter().any(|def| def.id == state.id));
            });
        } else {
            let mut ids = self.definitions.map_visible(|definition| definition.id);
            ids.sort_unstable();
            self.states.with_visible(|states| {
                kept.extend(
                    states
                        .iter()
                        .copied()
                        .filter(|s| ids.binary_search(&s.id).is_ok()),
                );
            });
        }
        let capacity =
            go_64_slice_decode_capacity(count, kept.len(), 16, GoSliceElementLayout::NoPointers);
        GoSharedSlice::from_vec_with_capacity(kept, capacity)
    }

    /// Go `ClearReorgIntermediateInfo`: reset the in-progress DDL fields.
    pub fn clear_reorg_intermediate_info(&mut self) {
        self.ddl_action = ActionType::ACTION_NONE;
        self.ddl_state = SchemaState::NONE;
        self.ddl_type = PartitionType::NONE;
        self.ddl_expr = String::new();
        self.ddl_columns = GoSharedSlice::default();
        self.new_table_id = 0;
        self.ddl_changed_index = None;
    }

    /// Go `FindPartitionDefinitionByName`: index of the partition named
    /// `name` (case-insensitive), or `-1`.
    #[must_use]
    pub fn find_partition_definition_by_name(&self, name: &str) -> i64 {
        let low = tidb_mysql::to_lowercase_cow(name);
        self.definitions.with_visible(|definitions| {
            partition_name_position(definitions, &low).map_or(-1, |i| i as i64)
        })
    }

    /// Go `GetPartitionIDByName`: the ID of the partition named `name`
    /// (case-insensitive), or `-1`.
    #[must_use]
    pub fn get_partition_id_by_name(&self, name: &str) -> i64 {
        let low = tidb_mysql::to_lowercase_cow(name);
        self.definitions.with_visible(|definitions| {
            partition_name_position(definitions, &low).map_or(-1, |i| definitions[i].id)
        })
    }

    /// Go `findNextNonTouchedPartitionID`: return the next definition after
    /// `current_id` that is not present in `dropping_definitions`, or zero
    /// when the current definition is unknown, last, or has no untouched
    /// successor.
    #[must_use]
    pub fn find_next_non_touched_partition_id(&self, current_id: i64) -> i64 {
        let definitions = self.definitions.snapshot();
        let Some(current) = definitions
            .iter()
            .position(|definition| definition.id == current_id)
        else {
            return 0;
        };
        let dropping = self.dropping_definitions.snapshot();
        definitions
            .iter()
            .skip(current + 1)
            .find(|candidate| !dropping.iter().any(|dropped| dropped.id == candidate.id))
            .map_or(0, |candidate| candidate.id)
    }

    /// Go `GetDefaultListPartition`: the first empty/default LIST partition.
    #[must_use]
    pub fn get_default_list_partition(&self) -> isize {
        if self.partition_type != PartitionType::LIST {
            return -1;
        }
        self.definitions.with_visible(|definitions| {
            definitions
                .iter()
                .position(|definition| {
                    definition.in_values.is_empty()
                        || definition.in_values.with_visible(|tuples| {
                            tuples.iter().any(|tuple| {
                                tuple.len() == 1
                                    && tuple.with_visible(|values| values[0] == "DEFAULT")
                            })
                        })
                })
                .map_or(-1, |index| index as isize)
        })
    }

    /// Go `CanHaveOverlappingDroppingPartition`.
    #[must_use]
    pub fn can_have_overlapping_dropping_partition(&self) -> bool {
        self.ddl_action == ActionType::ACTION_DROP_TABLE_PARTITION
            && self.ddl_state == SchemaState::WRITE_ONLY
    }

    /// Go `ReplaceWithOverlappingPartitionIdx`. `Some(error)` is the Rust
    /// equivalent of a non-nil Go error and is cleared only when a valid
    /// replacement exists.
    pub fn replace_with_overlapping_partition_idx<E>(
        &self,
        mut index: isize,
        mut error: Option<E>,
    ) -> (isize, Option<E>) {
        if error.is_some() && index >= 0 {
            index = self.get_overlapping_dropping_partition_idx(index);
            if index >= 0 {
                error = None;
            }
        }
        (index, error)
    }

    /// Go `GetOverlappingDroppingPartitionIdx`.
    #[inline]
    #[must_use]
    pub fn get_overlapping_dropping_partition_idx(&self, index: isize) -> isize {
        if index < 0 || index as usize >= self.definitions.len() {
            return -1;
        }
        if !self.can_have_overlapping_dropping_partition() || self.dropping_definitions.is_empty() {
            return index;
        }
        match self.partition_type {
            PartitionType::RANGE => self.first_non_dropping_range_partition(index as usize),
            PartitionType::LIST => {
                if !self.is_dropping(index) {
                    return index;
                }
                let default_index = self.get_default_list_partition();
                if default_index == index {
                    -1
                } else {
                    default_index
                }
            }
            _ => index,
        }
    }

    fn first_non_dropping_range_partition(&self, start: usize) -> isize {
        const INLINE_DROPPED_IDS: usize = 8;
        let count = self.dropping_definitions.len();
        if count <= INLINE_DROPPED_IDS {
            let mut ids = [0; INLINE_DROPPED_IDS];
            self.dropping_definitions.with_visible(|definitions| {
                for (id, definition) in ids.iter_mut().zip(definitions) {
                    *id = definition.id;
                }
            });
            return self.definitions.with_visible(|definitions| {
                definitions[start..]
                    .iter()
                    .position(|definition| !ids[..count].contains(&definition.id))
                    .map_or(-1, |offset| (start + offset) as isize)
            });
        }

        // Most reads need just one membership check. Index the dropped IDs
        // when a run of consecutive drops would repeat the linear scan.
        let mut candidates = start..self.definitions.len();
        for index in candidates.by_ref().take(4) {
            if !self.is_dropping(index as isize) {
                return index as isize;
            }
        }
        if candidates.is_empty() {
            return -1;
        }
        // Read each backing separately because the two headers may alias.
        let mut dropped = self
            .dropping_definitions
            .map_visible(|definition| definition.id);
        dropped.sort_unstable();
        self.definitions.with_visible(|definitions| {
            let mut next = 0;
            for index in candidates {
                let id = definitions[index].id;
                // Consecutive partition IDs in definition order can be
                // matched in one pass. Reordered and repeated IDs use lookup.
                if dropped.get(next) == Some(&id) {
                    next += 1;
                } else if let Ok(found) = dropped.binary_search(&id) {
                    next = found + 1;
                } else {
                    return index as isize;
                }
            }
            -1
        })
    }

    /// Go `IsDropping`. An empty dropping list never examines `index`.
    /// Otherwise an out-of-bounds index panics as in Go.
    #[must_use]
    pub fn is_dropping(&self, index: isize) -> bool {
        if self.dropping_definitions.is_empty() {
            return false;
        }
        let id = self
            .definitions
            .with_visible(|definitions| definitions[index as usize].id);
        self.dropping_definitions
            .with_visible(|definitions| definitions.iter().any(|definition| definition.id == id))
    }

    /// Go `SetOriginalPartitionIDs`.
    pub fn set_original_partition_ids(&mut self) {
        self.original_partition_ids_order =
            Self::partition_ids(&self.definitions, self.definitions.len());
    }

    fn partition_ids(
        definitions: &GoSharedSlice<PartitionDefinition>,
        initial_capacity: usize,
    ) -> GoSharedSlice<i64> {
        // Go appends IDs one by one. Compute the resulting capacity before
        // filling the new backing array, including any resliceable zero tail.
        let capacity = go_64_slice_decode_capacity(
            initial_capacity,
            definitions.len(),
            8,
            GoSliceElementLayout::NoPointers,
        );
        let ids = definitions.with_visible(|defs| {
            let mut ids = Vec::with_capacity(capacity);
            ids.extend(defs.iter().map(|d| d.id));
            ids
        });
        GoSharedSlice::from_vec_with_capacity(ids, capacity)
    }

    /// Go `IDsInDDLToIgnore`, including the returned slice header's nil,
    /// capacity, and backing-alias behavior.
    #[must_use]
    pub fn ids_in_ddl_to_ignore(&self) -> GoSharedSlice<i64> {
        match self.ddl_action {
            ActionType::ACTION_TRUNCATE_TABLE_PARTITION => match self.ddl_state {
                SchemaState::WRITE_ONLY => self.new_partition_ids.clone(),
                SchemaState::DELETE_ONLY | SchemaState::DELETE_REORGANIZATION
                    if !self.dropping_definitions.is_empty() =>
                {
                    Self::partition_ids(&self.dropping_definitions, self.dropping_definitions.len())
                }
                _ => GoSharedSlice::default(),
            },
            ActionType::ACTION_DROP_TABLE_PARTITION if !self.dropping_definitions.is_empty() => {
                Self::partition_ids(&self.dropping_definitions, self.dropping_definitions.len())
            }
            // Reorganize-family DDLs fill DroppingDefinitions before the
            // backfill while Definitions still holds them; they are ignored
            // only once the backfill swaps Definitions.
            ActionType::ACTION_REORGANIZE_PARTITION
            | ActionType::ACTION_REMOVE_PARTITIONING
            | ActionType::ACTION_ALTER_TABLE_PARTITIONING
                if matches!(
                    self.ddl_state,
                    SchemaState::DELETE_REORGANIZATION | SchemaState::PUBLIC
                ) && !self.dropping_definitions.is_empty() =>
            {
                Self::partition_ids(&self.dropping_definitions, self.dropping_definitions.len())
            }
            ActionType::ACTION_ADD_TABLE_PARTITION if !self.adding_definitions.is_empty() => {
                Self::partition_ids(&self.adding_definitions, self.dropping_definitions.len())
            }
            _ => GoSharedSlice::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn def(id: i64, name: &str) -> PartitionDefinition {
        PartitionDefinition {
            id,
            name: CiString::new(name),
            ..Default::default()
        }
    }

    /// Go `TestPartitionIDsInDDLToIgnore`.
    #[test]
    fn partition_ids_in_ddl_to_ignore() {
        let dropping = || GoSharedSlice::from(vec![def(101, "p1"), def(102, "p2")]);
        let drop_pi = PartitionInfo {
            ddl_action: ActionType::ACTION_DROP_TABLE_PARTITION,
            dropping_definitions: dropping(),
            ..Default::default()
        };
        assert_eq!(drop_pi.ids_in_ddl_to_ignore().snapshot(), vec![101, 102]);
        for action in [
            ActionType::ACTION_REORGANIZE_PARTITION,
            ActionType::ACTION_REMOVE_PARTITIONING,
            ActionType::ACTION_ALTER_TABLE_PARTITIONING,
        ] {
            let mut pi = PartitionInfo {
                ddl_action: action,
                ddl_state: SchemaState::DELETE_ONLY,
                dropping_definitions: dropping(),
                ..Default::default()
            };
            assert!(
                pi.ids_in_ddl_to_ignore().snapshot().is_empty(),
                "{action:?}"
            );
            pi.ddl_state = SchemaState::WRITE_REORGANIZATION;
            assert!(
                pi.ids_in_ddl_to_ignore().snapshot().is_empty(),
                "{action:?}"
            );
            pi.ddl_state = SchemaState::DELETE_REORGANIZATION;
            assert_eq!(
                pi.ids_in_ddl_to_ignore().snapshot(),
                vec![101, 102],
                "{action:?}"
            );
            pi.ddl_state = SchemaState::PUBLIC;
            assert_eq!(
                pi.ids_in_ddl_to_ignore().snapshot(),
                vec![101, 102],
                "{action:?}"
            );
        }
    }

    #[test]
    fn partition_definition_go_memory_usage() {
        assert_eq!(PartitionDefinition::memory_usage_pointer(None), 0);
        assert_eq!(PartitionDefinition::default().memory_usage(), 48);
        let tuple = GoSharedSlice::from(vec!["x".to_owned(), "yz".to_owned()]);
        let definition = PartitionDefinition {
            name: CiString::new("Part"),
            less_than: vec!["abc".to_owned()].into(),
            in_values: vec![tuple.clone()].into(),
            placement_policy_ref: Some(GoShared::new(PolicyRefInfo {
                id: 1,
                name: CiString::new("Policy"),
            })),
            ..Default::default()
        };
        assert_eq!(definition.memory_usage(), 114);
        tuple.set(0, "世界".to_owned());
        assert_eq!(definition.memory_usage(), 119);
    }

    #[test]
    fn partition_definition_clone_preserves_source_alias_policy() {
        assert!(std::panic::catch_unwind(|| PartitionDefinition::clone_pointer(None)).is_err());

        let empty_with_spare = GoSharedSlice::<String>::from_vec_with_capacity(Vec::new(), 4);
        let empty_clone = PartitionDefinition {
            less_than: empty_with_spare.clone(),
            ..Default::default()
        }
        .clone_like_go();
        assert!(empty_clone.less_than.is_allocated());
        assert_eq!(empty_clone.less_than.capacity(), 0);
        assert!(!empty_clone.less_than.backing_ptr_eq(&empty_with_spare));

        let less_than = GoSharedSlice::from_vec_with_capacity(
            (0..17).map(|index| index.to_string()).collect(),
            24,
        );
        let transitions = GoSharedSlice::from_vec_with_capacity(
            (0..18)
                .map(|index| StorageClassTransitRule {
                    tier: format!("tier-{index}"),
                    ..Default::default()
                })
                .collect(),
            24,
        );
        let inner = GoSharedSlice::from_vec(vec!["one".to_owned()]);
        let in_values = GoSharedSlice::from_vec_with_capacity(vec![inner], 3);
        let policy = GoShared::new(PolicyRefInfo {
            id: 7,
            name: CiString::new("p"),
        });
        let source = PartitionDefinition {
            less_than: less_than.clone(),
            in_values: in_values.clone(),
            placement_policy_ref: Some(policy.clone()),
            storage_class_transitions: transitions.clone(),
            ..Default::default()
        };
        let structural = source.clone();
        assert!(structural.less_than.backing_ptr_eq(&source.less_than));
        assert!(structural.in_values.backing_ptr_eq(&source.in_values));
        assert!(structural
            .placement_policy_ref
            .as_ref()
            .unwrap()
            .ptr_eq(&policy));
        let cloned = source.clone_like_go();

        assert!(!cloned.less_than.backing_ptr_eq(&less_than));
        assert_eq!(cloned.less_than.capacity(), 18);
        cloned.less_than.set(0, "clone".to_owned());
        assert_eq!(less_than.get(0), "0");
        assert!(!cloned
            .storage_class_transitions
            .backing_ptr_eq(&transitions));
        assert_eq!(cloned.storage_class_transitions.capacity(), 19);
        cloned
            .storage_class_transitions
            .update(0, |rule| rule.tier = "clone".to_owned());
        assert_eq!(transitions.get(0).tier, "tier-0");

        assert!(cloned.in_values.backing_ptr_eq(&in_values));
        let replacement = GoSharedSlice::from_vec(vec!["replacement".to_owned()]);
        cloned.in_values.set(0, replacement.clone());
        assert!(source.in_values.get(0).backing_ptr_eq(&replacement));
        assert!(cloned
            .placement_policy_ref
            .as_ref()
            .unwrap()
            .ptr_eq(&policy));
        cloned.placement_policy_ref.as_ref().unwrap().write().id = 8;
        assert_eq!(source.placement_policy_ref.as_ref().unwrap().read().id, 8);
    }

    #[test]
    fn partition_info_clone_preserves_source_container_policies() {
        assert!(std::panic::catch_unwind(|| PartitionInfo::clone_pointer(None)).is_err());
        let serialized_pointer =
            serde_json::to_value(GoShared::new(PartitionInfo::default())).unwrap();
        assert_eq!(serialized_pointer["definitions"], serde_json::Value::Null);

        let nil = PartitionInfo::default().clone_like_go();
        assert!(!nil.columns.is_allocated());
        assert!(nil.definitions.is_allocated());
        assert!(nil.adding_definitions.is_allocated());
        assert!(nil.dropping_definitions.is_allocated());

        let allocated_empty = GoSharedSlice::<PartitionDefinition>::from_vec(Vec::new());
        let empty_source = PartitionInfo {
            definitions: allocated_empty.clone(),
            ..Default::default()
        };
        let empty_clone = empty_source.clone_like_go();
        assert!(empty_clone.definitions.is_allocated());
        assert!(!empty_clone.definitions.backing_ptr_eq(&allocated_empty));
        assert_eq!(empty_clone.definitions.capacity(), 0);

        let columns = GoSharedSlice::from_vec_with_capacity(
            (0..18)
                .map(|index| CiString::new(format!("c{index}")))
                .collect(),
            24,
        );
        let definitions = GoSharedSlice::from_vec_with_capacity(
            vec![PartitionDefinition {
                id: 1,
                less_than: vec!["10".to_owned()].into(),
                in_values: vec![GoSharedSlice::from(vec!["one".to_owned()])].into(),
                ..Default::default()
            }],
            4,
        );
        let new_ids = GoSharedSlice::from_vec_with_capacity(vec![10_i64], 3);
        let original_ids = GoSharedSlice::from_vec(vec![1_i64]);
        let states = GoSharedSlice::from_vec(vec![PartitionState {
            id: 1,
            state: SchemaState::PUBLIC,
        }]);
        let ddl_columns = GoSharedSlice::from_vec(vec![CiString::new("a")]);
        let ddl_updates = GoSharedSlice::from_vec(vec![UpdateIndexInfo {
            index_name: "i".to_owned(),
            global: false,
        }]);
        let changed = GoShared::new(BTreeMap::from([(1, true)]));
        let source = PartitionInfo {
            columns: columns.clone(),
            definitions: definitions.clone(),
            adding_definitions: definitions.clone(),
            dropping_definitions: definitions.clone(),
            new_partition_ids: new_ids.clone(),
            original_partition_ids_order: original_ids.clone(),
            states: states.clone(),
            ddl_columns: ddl_columns.clone(),
            ddl_update_indexes: ddl_updates.clone(),
            ddl_changed_index: Some(changed.clone()),
            ..Default::default()
        };
        let structural = source.clone();
        assert!(structural.columns.backing_ptr_eq(&source.columns));
        assert!(structural.definitions.backing_ptr_eq(&source.definitions));
        assert!(structural.new_partition_ids.backing_ptr_eq(&new_ids));
        let cloned = source.clone_like_go();

        assert!(!cloned.columns.backing_ptr_eq(&columns));
        assert_eq!(cloned.columns.capacity(), 19);
        for cloned_definitions in [
            &cloned.definitions,
            &cloned.adding_definitions,
            &cloned.dropping_definitions,
        ] {
            assert!(!cloned_definitions.backing_ptr_eq(&definitions));
            assert_eq!(cloned_definitions.capacity(), definitions.len());
        }
        cloned.definitions.update(0, |definition| definition.id = 2);
        assert_eq!(definitions.get(0).id, 1);
        cloned
            .definitions
            .update(0, |definition| definition.less_than.set(0, "20".to_owned()));
        assert_eq!(definitions.get(0).less_than.get(0), "10");
        let replacement = GoSharedSlice::from(vec!["replacement".to_owned()]);
        cloned
            .definitions
            .get(0)
            .in_values
            .set(0, replacement.clone());
        assert!(definitions
            .get(0)
            .in_values
            .get(0)
            .backing_ptr_eq(&replacement));

        assert!(cloned.new_partition_ids.backing_ptr_eq(&new_ids));
        assert!(cloned
            .original_partition_ids_order
            .backing_ptr_eq(&original_ids));
        assert!(cloned.states.backing_ptr_eq(&states));
        assert!(cloned.ddl_columns.backing_ptr_eq(&ddl_columns));
        assert!(cloned.ddl_update_indexes.backing_ptr_eq(&ddl_updates));
        assert!(cloned.ddl_changed_index.as_ref().unwrap().ptr_eq(&changed));
        cloned.new_partition_ids.set(0, 11);
        cloned
            .states
            .update(0, |state| state.state = SchemaState::WRITE_ONLY);
        cloned
            .ddl_update_indexes
            .update(0, |index| index.global = true);
        cloned
            .ddl_changed_index
            .as_ref()
            .unwrap()
            .write()
            .insert(2, false);
        assert_eq!(source.new_partition_ids.get(0), 11);
        assert_eq!(source.states.get(0).state, SchemaState::WRITE_ONLY);
        assert!(source.ddl_update_indexes.get(0).global);
        assert_eq!(
            source.ddl_changed_index.as_ref().unwrap().read().get(&2),
            Some(&false)
        );
    }

    #[test]
    fn name_and_id_lookup() {
        let pi = PartitionInfo {
            definitions: vec![def(10, "p0"), def(20, "P1")].into(),
            ..Default::default()
        };
        assert_eq!(pi.get_name_by_id(20), "P1");
        assert_eq!(pi.get_name_by_id(99), "");
        // Case-insensitive name lookup.
        assert_eq!(pi.find_partition_definition_by_name("p1"), 1);
        assert_eq!(pi.find_partition_definition_by_name("nope"), -1);
        assert_eq!(pi.get_partition_id_by_name("P0"), 10);
        assert_eq!(pi.get_partition_id_by_name("x"), -1);

        let simple_case = PartitionInfo {
            definitions: vec![def(30, "i")].into(),
            ..Default::default()
        };
        assert_eq!(simple_case.find_partition_definition_by_name("\u{130}"), 0);
        assert_eq!(simple_case.get_partition_id_by_name("\u{130}"), 30);
    }

    #[test]
    fn partition_name_scans_compare_every_byte_in_both_directions() {
        for len in [16, 17, 23, 24, 31, 32, 33, 64] {
            let key = "a".repeat(len);
            for index in 0..len {
                let mut other = key.clone();
                other.replace_range(index..index + 1, "b");
                let definitions = [def(1, &other), def(2, &key), def(3, &other)];
                assert_eq!(partition_name_position(&definitions, &key), Some(1));
                assert_eq!(partition_name_rposition(&definitions, &key), Some(1));
                assert_eq!(partition_name_position(&definitions, &other), Some(0));
                assert_eq!(partition_name_rposition(&definitions, &other), Some(2));
            }
        }
    }

    #[test]
    fn state_get_set_gc() {
        let mut pi = PartitionInfo {
            definitions: vec![def(10, "p0"), def(20, "p1")].into(),
            ..Default::default()
        };
        // Default state is Public.
        assert_eq!(pi.get_state_by_id(10), SchemaState::PUBLIC);
        pi.set_state_by_id(10, SchemaState::DELETE_ONLY);
        assert_eq!(pi.get_state_by_id(10), SchemaState::DELETE_ONLY);
        // Update-in-place, no duplicate.
        pi.set_state_by_id(10, SchemaState::WRITE_ONLY);
        assert_eq!(pi.states.len(), 1);
        // A state for a nonexistent definition is GC'd.
        pi.set_state_by_id(999, SchemaState::PUBLIC);
        assert_eq!(pi.states.len(), 2);
        pi.gc_partition_states();
        assert_eq!(pi.states.len(), 1);
        assert_eq!(pi.get_state_by_id(10), SchemaState::WRITE_ONLY);
    }

    #[test]
    fn gc_keeps_duplicate_states_in_order_and_detaches_from_old_headers() {
        let definitions = (0..16).rev().map(|id| def(id, "p")).collect::<Vec<_>>();
        let states = (0..32)
            .map(|i| PartitionState {
                id: if i % 8 == 0 { -1 } else { i % 7 },
                state: if i % 2 == 0 {
                    SchemaState::DELETE_ONLY
                } else {
                    SchemaState::WRITE_ONLY
                },
            })
            .collect::<Vec<_>>();
        let mut info = PartitionInfo {
            definitions: definitions.into(),
            states: states.clone().into(),
            ..Default::default()
        };
        let old = info.states.clone();
        info.gc_partition_states();
        assert_eq!(old.snapshot(), states);
        assert!(!info.states.backing_ptr_eq(&old));
        assert_eq!(info.states.capacity(), 32);
        let expected = states.into_iter().filter(|s| s.id >= 0).collect::<Vec<_>>();
        assert_eq!(info.states.snapshot(), expected);
    }

    #[test]
    fn indexed_range_overlap_respects_shared_definitions_and_duplicate_ids() {
        let definitions =
            GoSharedSlice::from_vec((1..=16).map(|id| def(id, "p")).collect::<Vec<_>>());
        let mut dropping_definitions = definitions.clone();
        dropping_definitions.delete_go(12, 16);
        definitions.set(12, def(2, "repeated"));
        definitions.set(13, def(14, "kept"));
        definitions.set(14, def(15, "kept_later"));
        let mut range = PartitionInfo {
            partition_type: PartitionType::RANGE,
            definitions,
            dropping_definitions,
            ddl_action: ActionType::ACTION_DROP_TABLE_PARTITION,
            ddl_state: SchemaState::WRITE_ONLY,
            ..Default::default()
        };
        assert!(range
            .definitions
            .backing_ptr_eq(&range.dropping_definitions));
        assert_eq!(range.get_overlapping_dropping_partition_idx(0), 13);
        range.definitions.set(13, def(20, "dropped_too"));
        let reversed = (1..=12).rev().chain([20]).map(|id| def(id, "drop"));
        range.dropping_definitions = reversed.collect::<Vec<_>>().into();
        assert_eq!(range.get_overlapping_dropping_partition_idx(0), 14);
    }

    #[test]
    fn empty_dropping_list_never_indexes_partition_definitions() {
        let partition = PartitionInfo::default();
        assert!(!partition.is_dropping(-1));
        assert!(!partition.is_dropping(0));
    }

    #[test]
    fn default_and_overlapping_partition_boundaries() {
        let mut range = PartitionInfo {
            partition_type: PartitionType::RANGE,
            definitions: vec![def(1, "p0"), def(2, "p1"), def(3, "p2")].into(),
            dropping_definitions: vec![def(1, "p0"), def(2, "p1")].into(),
            ddl_action: ActionType::ACTION_DROP_TABLE_PARTITION,
            ddl_state: SchemaState::WRITE_ONLY,
            ..Default::default()
        };
        assert_eq!(range.get_default_list_partition(), -1);
        assert_eq!(range.get_overlapping_dropping_partition_idx(-1), -1);
        assert!(std::panic::catch_unwind(|| range.is_dropping(-1)).is_err());
        assert!(range.is_dropping(0));
        assert_eq!(range.get_overlapping_dropping_partition_idx(0), 2);
        assert_eq!(range.get_overlapping_dropping_partition_idx(2), 2);
        let (index, error) = range.replace_with_overlapping_partition_idx(0, Some("dropped"));
        assert_eq!(index, 2);
        assert!(error.is_none());
        range.dropping_definitions = vec![def(1, "p0"), def(2, "p1"), def(3, "p2")].into();
        let (index, error) = range.replace_with_overlapping_partition_idx(0, Some("dropped"));
        assert_eq!(index, -1);
        assert_eq!(error, Some("dropped"));

        let list = PartitionInfo {
            partition_type: PartitionType::LIST,
            definitions: vec![
                PartitionDefinition {
                    id: 1,
                    name: CiString::new("p0"),
                    in_values: vec![GoSharedSlice::from(vec!["1".to_owned()])].into(),
                    ..Default::default()
                },
                PartitionDefinition {
                    id: 2,
                    name: CiString::new("pd"),
                    in_values: vec![GoSharedSlice::from(vec!["DEFAULT".to_owned()])].into(),
                    ..Default::default()
                },
            ]
            .into(),
            dropping_definitions: vec![def(1, "p0")].into(),
            ddl_action: ActionType::ACTION_DROP_TABLE_PARTITION,
            ddl_state: SchemaState::WRITE_ONLY,
            ..Default::default()
        };
        assert_eq!(list.get_default_list_partition(), 1);
        assert_eq!(list.get_overlapping_dropping_partition_idx(0), 1);
    }

    #[test]
    fn metadata_scans_follow_aliases_and_return_the_first_match() {
        let mut pi = PartitionInfo {
            definitions: vec![def(7, "First"), def(9, "p0001"), def(7, "P0001")].into(),
            states: vec![
                PartitionState {
                    id: 7,
                    state: SchemaState::WRITE_ONLY,
                },
                PartitionState {
                    id: 7,
                    state: SchemaState::DELETE_ONLY,
                },
            ]
            .into(),
            ..Default::default()
        };
        let definitions = pi.definitions.clone();
        let states = pi.states.clone();
        assert_eq!(pi.get_name_by_id(7), "First");
        assert_eq!(pi.find_partition_definition_by_name("P0001"), 1);
        assert_eq!(pi.get_partition_id_by_name("P0001"), 9);
        pi.set_original_partition_ids();
        definitions.set(0, def(11, "p0001"));
        assert_eq!(pi.get_name_by_id(7), "P0001");
        assert_eq!(pi.get_partition_id_by_name("P0001"), 11);
        assert_eq!(pi.original_partition_ids_order.snapshot(), [7, 9, 7]);
        pi.set_state_by_id(7, SchemaState::PUBLIC);
        assert_eq!(states.get(0).state, SchemaState::PUBLIC);
        assert_eq!(states.get(1).state, SchemaState::DELETE_ONLY);
    }

    #[test]
    fn partition_id_visibility_boundaries() {
        let mut partition = PartitionInfo {
            definitions: vec![def(1, "p0"), def(2, "p1")].into(),
            adding_definitions: vec![def(3, "p2")].into(),
            dropping_definitions: vec![def(1, "p0")].into(),
            new_partition_ids: vec![10, 20].into(),
            ..Default::default()
        };
        partition.set_original_partition_ids();
        assert_eq!(
            partition.original_partition_ids_order.snapshot(),
            vec![1, 2]
        );

        partition.ddl_action = ActionType::ACTION_TRUNCATE_TABLE_PARTITION;
        partition.ddl_state = SchemaState::WRITE_ONLY;
        let write_only = partition.ids_in_ddl_to_ignore();
        assert!(write_only.backing_ptr_eq(&partition.new_partition_ids));
        assert_eq!(write_only.snapshot(), vec![10, 20]);
        partition.ddl_state = SchemaState::DELETE_ONLY;
        let truncating = partition.ids_in_ddl_to_ignore();
        assert_eq!(truncating.snapshot(), vec![1]);
        assert_eq!(truncating.capacity(), 1);
        partition.ddl_action = ActionType::ACTION_DROP_TABLE_PARTITION;
        let dropping = partition.ids_in_ddl_to_ignore();
        assert_eq!(dropping.snapshot(), vec![1]);
        assert_eq!(dropping.capacity(), 1);
        partition.ddl_action = ActionType::ACTION_ADD_TABLE_PARTITION;
        partition.adding_definitions = vec![def(3, "p2"), def(4, "p3"), def(5, "p4")].into();
        let adding = partition.ids_in_ddl_to_ignore();
        assert_eq!(adding.snapshot(), vec![3, 4, 5]);
        // Go starts at the dropping count (one) and grows to four for three IDs.
        assert_eq!(adding.capacity(), 4);
        partition.ddl_action = ActionType::ACTION_NONE;
        let none = partition.ids_in_ddl_to_ignore();
        assert!(!none.is_allocated());
    }

    #[test]
    fn receiver_reuses_nested_and_scalar_slice_backing_through_errors_and_growth() {
        let inner0 = GoSharedSlice::from_vec_with_capacity(
            vec!["old0".to_owned(), "old1".to_owned(), "old2".to_owned()],
            3,
        );
        let inner1 = GoSharedSlice::from_vec(vec!["one".to_owned()]);
        let inner2 = GoSharedSlice::from_vec(vec!["two".to_owned()]);
        let outer = GoSharedSlice::from_vec_with_capacity(
            vec![inner0.clone(), inner1.clone(), inner2.clone()],
            3,
        );
        let outer_alias = outer.clone();
        let mut definition = PartitionDefinition {
            in_values: outer,
            ..Default::default()
        };

        assert!(definition
            .decode(br#"{"in_values":[["new",7,"tail"],null,5,["z"]],"comment":"after"}"#,)
            .is_err());
        assert_eq!(definition.comment, "after");
        assert_eq!(definition.in_values.len(), 4);
        assert_eq!(definition.in_values.capacity(), 6);
        assert!(!definition.in_values.backing_ptr_eq(&outer_alias));
        assert_eq!(outer_alias.len(), 3);
        assert_eq!(outer_alias.capacity(), 3);
        assert_eq!(outer_alias.get(0).snapshot(), ["new", "old1", "tail"]);
        assert!(outer_alias.get(0).backing_ptr_eq(&inner0));
        assert!(!outer_alias.get(1).is_allocated());
        assert!(outer_alias.get(2).backing_ptr_eq(&inner2));
        assert_eq!(definition.in_values.get(3).snapshot(), ["z"]);

        let ids = GoSharedSlice::from_vec_with_capacity(vec![1_i64, 2, 3], 3);
        let ids_alias = ids.clone();
        let mut partition = PartitionInfo {
            new_partition_ids: ids,
            num: 1,
            ..Default::default()
        };
        assert!(partition
            .decode(br#"{"new_partition_ids":[9,null,"bad",4],"num":8}"#)
            .is_err());
        assert_eq!(partition.num, 8);
        assert_eq!(partition.new_partition_ids.snapshot(), [9, 2, 3, 4]);
        assert_eq!(partition.new_partition_ids.capacity(), 6);
        assert!(!partition.new_partition_ids.backing_ptr_eq(&ids_alias));
        assert_eq!(ids_alias.snapshot(), [9, 2, 3]);
    }

    #[test]
    fn legacy_partition_name_keeps_decoded_private_use_characters() {
        let mut definition = PartitionDefinition::default();
        definition
            .decode(r#"{"name":"A\uDBFF\uDF80"}"#.as_bytes())
            .unwrap();
        assert_eq!(definition.name.original(), "A\u{10ff80}");
        assert_eq!(definition.name.lowercase(), "a\u{10ff80}");
    }

    #[test]
    fn fatal_cistr_in_definition_stops_after_installing_partial_current_slot() {
        let definitions = GoSharedSlice::from_vec_with_capacity(Vec::new(), 3);
        let backing_alias = definitions.clone();
        let mut partition = PartitionInfo {
            definitions,
            num: 7,
            ..Default::default()
        };

        assert!(partition
            .decode(
                br#"{"definitions":[{"id":2,"name":{"O":"new","L":7},"comment":"must-not-run"},{"id":3}],"num":8}"#,
            )
            .is_err());
        assert_eq!(partition.definitions.len(), 1);
        assert_eq!(partition.definitions.capacity(), 3);
        assert!(partition.definitions.backing_ptr_eq(&backing_alias));
        let partial = partition.definitions.get(0);
        assert_eq!(partial.id, 2);
        assert_eq!(partial.name.original(), "new");
        assert_eq!(partial.name.lowercase(), "");
        assert_eq!(partial.comment, "");
        assert_eq!(partition.num, 7);
    }

    #[test]
    fn shared_int_bool_map_retains_identity_old_keys_and_recoverable_updates() {
        let map = GoShared::new(BTreeMap::from([(9_i64, true), (1, true)]));
        let alias = map.clone();
        let mut partition = PartitionInfo {
            ddl_changed_index: Some(map),
            num: 1,
            ..Default::default()
        };

        assert!(partition
            .decode(
                br#"{"ddl_changed_index":{"01":false,"1":true,"bad":true,"2":"x","3":null},"num":8}"#,
            )
            .is_err());
        assert!(partition.ddl_changed_index.as_ref().unwrap().ptr_eq(&alias));
        assert_eq!(partition.num, 8);
        assert_eq!(
            *alias.read(),
            BTreeMap::from([(1_i64, true), (2, false), (3, false), (9, true)])
        );

        partition.decode(br#"{"ddl_changed_index":null}"#).unwrap();
        assert!(partition.ddl_changed_index.is_none());
        assert_eq!(alias.read().len(), 4);

        let mut allocated_empty = PartitionInfo::default();
        allocated_empty
            .decode(br#"{"ddl_changed_index":{}}"#)
            .unwrap();
        assert!(allocated_empty.ddl_changed_index.is_some());
        assert!(allocated_empty
            .ddl_changed_index
            .as_ref()
            .unwrap()
            .read()
            .is_empty());
    }

    #[test]
    fn table_receiver_reuses_partition_pointer_and_transition_backing() {
        use crate::engine_attribute::StorageClassTransitRule;
        use crate::table_info::TableInfo;

        let old_partition = GoShared::new(PartitionInfo {
            num: 1,
            ..Default::default()
        });
        let mut table = TableInfo {
            partition: Some(old_partition.clone()),
            comment: "old".to_owned(),
            ..Default::default()
        };
        table
            .decode(
                br#"{"partition":{"num":2},"PARTITION":null,"partition":{"num":3},"comment":"after"}"#,
            )
            .unwrap();
        assert_eq!(old_partition.read().num, 2);
        let new_partition = table.partition.as_ref().unwrap();
        assert!(!new_partition.ptr_eq(&old_partition));
        assert_eq!(new_partition.read().num, 3);
        assert_eq!(table.comment, "after");

        let transitions = GoSharedSlice::from_vec_with_capacity(
            vec![
                StorageClassTransitRule {
                    tier: "old".to_owned(),
                    after_days: 7,
                    after_seconds: 0,
                },
                StorageClassTransitRule::default(),
                StorageClassTransitRule::default(),
            ],
            3,
        );
        let transitions_alias = transitions.clone();
        let mut table = TableInfo {
            storage_class_transitions: transitions,
            ..Default::default()
        };
        assert!(table
            .decode(
                br#"{"storage_class_transitions":[{"after_days":"x","tier":"changed"},{"tier":"two"},{"tier":"three"},{"tier":"four"}],"revision":9}"#,
            )
            .is_err());
        assert_eq!(table.revision, 9);
        assert_eq!(table.storage_class_transitions.len(), 4);
        assert_eq!(table.storage_class_transitions.capacity(), 6);
        assert!(!table
            .storage_class_transitions
            .backing_ptr_eq(&transitions_alias));
        assert_eq!(transitions_alias.get(0).tier, "changed");
        assert_eq!(transitions_alias.get(0).after_days, 7);
        assert_eq!(transitions_alias.get(1).tier, "two");
        assert_eq!(transitions_alias.get(2).tier, "three");
        assert_eq!(table.storage_class_transitions.get(3).tier, "four");

        let mut syntax = TableInfo {
            partition: Some(old_partition.clone()),
            comment: "sentinel".to_owned(),
            ..Default::default()
        };
        assert!(syntax.decode(br#"{"partition":{"num":99},"#).is_err());
        assert_eq!(old_partition.read().num, 2);
        assert_eq!(syntax.comment, "sentinel");
    }

    // Field order, tag names, and nil/allocated slice bytes compared against
    // Go's json.Marshal.
    #[test]
    fn partition_info_json_matches_go() {
        let go = r#"{"type":1,"expr":"a","columns":[{"O":"c","L":"c"}],"enable":true,"is_empty_columns":false,"definitions":[{"id":1,"name":{"O":"p0","L":"p0"},"less_than":["10"],"in_values":null,"policy_ref_info":null}],"adding_definitions":null,"dropping_definitions":null,"states":[{"id":1,"state":5}],"num":2,"ddl_state":0,"ddl_changed_index":{"10":false,"2":true}}"#;
        let pi: PartitionInfo = serde_json::from_str(go).unwrap();
        assert_eq!(pi.partition_type, PartitionType::RANGE);
        assert_eq!(pi.definitions.len(), 1);
        assert_eq!(pi.definitions.get(0).name.original(), "p0");
        assert!(pi.definitions.get(0).in_values.is_empty());
        assert!(pi.adding_definitions.is_empty());
        assert_eq!(pi.states.get(0).state, SchemaState::PUBLIC);
        assert_eq!(pi.num, 2);
        assert_eq!(
            pi.ddl_changed_index.as_ref().unwrap().read().get(&10),
            Some(&false)
        );

        assert_eq!(serde_json::to_string(&pi).unwrap(), go);

        let folded: PartitionInfo =
            serde_json::from_str(r#"{"TyPe":1,"type":2,"ſtates":[{"ID":4,"STATE":5}]}"#).unwrap();
        assert_eq!(folded.partition_type, PartitionType::HASH);
        assert_eq!(
            folded.states.snapshot(),
            [PartitionState {
                id: 4,
                state: SchemaState::PUBLIC,
            }]
        );

        // Every omitempty field is absent from the zero value, as in Go.
        let empty = serde_json::to_string(&PartitionInfo::default()).unwrap();
        assert_eq!(
            empty,
            r#"{"type":0,"expr":"","columns":null,"enable":false,"is_empty_columns":false,"definitions":null,"adding_definitions":null,"dropping_definitions":null,"states":null,"num":0,"ddl_state":0}"#
        );
    }

    // Go's `PartitionType` is a plain `int`: any number survives Unmarshal and
    // Marshal untouched. Collapsing an unnamed value to `PartitionTypeNone`
    // would relabel this table "not partitioned" while `definitions` and `num`
    // stay populated -- an internally contradictory TableInfo, written back to
    // every node in the cluster on the first Rust DDL.
    #[test]
    fn unknown_partition_type_survives_round_trip() {
        let go = r#"{"type":9,"expr":"a","columns":null,"enable":true,"is_empty_columns":false,"definitions":[{"id":1,"name":{"O":"p0","L":"p0"},"less_than":["10"],"in_values":null,"policy_ref_info":null}],"adding_definitions":null,"dropping_definitions":null,"states":null,"num":2,"ddl_state":0}"#;
        let pi: PartitionInfo = serde_json::from_str(go).unwrap();
        assert_eq!(pi.partition_type, PartitionType(9));
        assert_eq!(pi.partition_type.sql(), "");
        assert_eq!(pi.definitions.len(), 1);
        assert_eq!(serde_json::to_string(&pi).unwrap(), go);
    }

    #[test]
    fn clear_reorg_and_storage_class() {
        let mut pi = PartitionInfo {
            ddl_type: PartitionType::HASH,
            new_table_id: 7,
            ddl_expr: "x".into(),
            ..Default::default()
        };
        pi.clear_reorg_intermediate_info();
        assert_eq!(pi.new_table_id, 0);
        assert!(pi.ddl_expr.is_empty());
        assert_eq!(pi.ddl_type, PartitionType::NONE);
        assert!(!pi.ddl_columns.is_allocated());
        assert!(pi.ddl_changed_index.is_none());

        let d = PartitionDefinition {
            storage_class_tier: "STANDARD".into(),
            ..Default::default()
        };
        assert_eq!(d.storage_class_string(), "STANDARD");
    }
}
