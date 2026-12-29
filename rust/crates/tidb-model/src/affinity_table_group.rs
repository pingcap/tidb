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

//! Go `pkg/meta/model/affinity_table_group.go`.

use tidb_ast::CiString;

use crate::SchemaState;

/// Go `MaxAffinityTableGroupPartitions`: the maximum partition count of an
/// affinity table group.
pub const MAX_AFFINITY_TABLE_GROUP_PARTITIONS: i64 = 8192;
/// Go `DefAffinityTableGroupMemberSlots`: the member slot count used when
/// MEMBER_SLOTS is omitted.
pub const DEF_AFFINITY_TABLE_GROUP_MEMBER_SLOTS: i64 = 65536;
/// Go `MaxAffinityTableGroupMemberSlots`: the maximum member slot count of an
/// affinity table group.
pub const MAX_AFFINITY_TABLE_GROUP_MEMBER_SLOTS: i64 = 1 << 24;
/// Go `MaxAffinityTableGroupIDs`: the maximum product of the partition count
/// and the member slot count of an affinity table group.
pub const MAX_AFFINITY_TABLE_GROUP_IDS: i64 = 1 << 32;

/// Go `AffinityTableGroupInfo`: the metadata of an affinity table group.
///
/// A group owns the physical IDs `[start_id, start_id +
/// partitions*member_slots)`. The partition with ordinal `i` of the member in
/// slot `s` has the physical ID `start_id + i*member_slots + s`, so partitions
/// with the same ordinal are adjacent in the key space and are covered by one
/// PD affinity group.
///
/// Creating a member table takes one slot of the group, and so does each
/// TRUNCATE of a member or its partitions. Slots are never returned, even if
/// the job fails or the table is dropped. When they run out, existing members
/// still work, but new members and TRUNCATE need a new group. `id`,
/// `partitions`, `member_slots` and `start_id` never change, because physical
/// IDs and row routing depend on them.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct AffinityTableGroupInfo {
    /// The group's ID.
    pub id: i64,
    /// The group's name.
    pub name: CiString,
    /// The number of partitions of every member.
    pub partitions: i64,
    /// The number of member slots.
    pub member_slots: i64,
    /// The first physical ID of the group.
    pub start_id: i64,
    /// The schema state.
    pub state: SchemaState,
}

impl AffinityTableGroupInfo {
    /// Go `OrdinalRange`: the physical ID range `[start, end)` of a partition
    /// ordinal.
    #[must_use]
    pub fn ordinal_range(&self, ordinal: i64) -> (i64, i64) {
        let start = self.start_id + ordinal * self.member_slots;
        (start, start + self.member_slots)
    }
}
