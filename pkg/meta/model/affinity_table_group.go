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

package model

import "github.com/pingcap/tidb/pkg/parser/ast"

const (
	// MaxAffinityTableGroupPartitions is the maximum partition count of an
	// affinity table group.
	MaxAffinityTableGroupPartitions = 8192
	// DefAffinityTableGroupMemberSlots is the member slot count used when
	// MEMBER_SLOTS is omitted.
	DefAffinityTableGroupMemberSlots = 65536
	// MaxAffinityTableGroupMemberSlots is the maximum member slot count of an
	// affinity table group.
	MaxAffinityTableGroupMemberSlots = 1 << 24
	// MaxAffinityTableGroupIDs is the maximum product of the partition count and
	// the member slot count of an affinity table group.
	MaxAffinityTableGroupIDs = 1 << 32
)

// AffinityTableGroupInfo is the metadata of an affinity table group.
//
// A group owns the physical IDs [StartID, StartID+Partitions*MemberSlots). The
// partition with ordinal i of the member in slot s has the physical ID
// StartID + i*MemberSlots + s, so partitions with the same ordinal are adjacent
// in the key space and are covered by one PD affinity group.
//
// Creating a member table takes one slot of the group, and so does each TRUNCATE
// of a member or its partitions. Slots are never returned, even if the job fails
// or the table is dropped. When they run out, existing members still work, but
// new members and TRUNCATE need a new group. ID, Partitions, MemberSlots and
// StartID never change, because physical IDs and row routing depend on them.
type AffinityTableGroupInfo struct {
	ID          int64       `json:"id"`
	Name        ast.CIStr   `json:"name"`
	Partitions  int64       `json:"partitions"`
	MemberSlots int64       `json:"member_slots"`
	StartID     int64       `json:"start_id"`
	State       SchemaState `json:"state"`
}

// OrdinalRange returns the physical ID range [start, end) of a partition ordinal.
func (g *AffinityTableGroupInfo) OrdinalRange(ordinal int64) (start, end int64) {
	start = g.StartID + ordinal*g.MemberSlots
	return start, start + g.MemberSlots
}
