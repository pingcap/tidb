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

package join

import (
	"context"
	"sync"

	"github.com/pingcap/tidb/pkg/executor/internal/exec"
)

// SharedHashTable is the hash table of one hash join of a plan, built once and probed by many
// executors of that join. An index join builds an executor of its inner side for every batch of
// outer rows, in several workers at a time: when the inner side is a hash join whose build side does
// not depend on the batch, the executors share the hash table instead of each reading the build side.
//
// The hash table is not written after the build, so the probes need no lock. It never spills: when
// the build spills, IsUsable returns false and every executor builds its own hash table.
type SharedHashTable struct {
	mu       sync.Mutex
	owner    *HashJoinV2Exec
	unusable bool
}

// Prepare builds the hash table if no executor did so yet. newOwner returns a join whose build side is
// the real one and whose probe side returns no rows. It returns false when the hash table can not be
// shared.
func (s *SharedHashTable) Prepare(ctx context.Context, newOwner func() (*HashJoinV2Exec, error)) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.owner != nil {
		return true, nil
	}
	if s.unusable {
		return false, nil
	}
	owner, err := newOwner()
	if err != nil {
		return false, err
	}
	owner.ReuseHashTable = true
	owner.SetKeepHashTableOnClose(true)
	if err = exec.Open(ctx, owner); err != nil {
		_ = exec.Close(owner)
		return false, err
	}
	chk := exec.NewFirstChunk(owner)
	for {
		if err = exec.Next(ctx, owner, chk); err != nil || chk.NumRows() == 0 {
			break
		}
	}
	closeErr := exec.Close(owner)
	if err == nil {
		err = closeErr
	}
	if err != nil {
		owner.ReleaseKeptHashTable()
		return false, err
	}
	if !owner.hashTableKept {
		// The build spilled.
		s.unusable = true
		return false, nil
	}
	s.owner = owner
	return true, nil
}

// Attach makes e, which is not opened yet, probe the shared hash table. e never opens its build side.
func (s *SharedHashTable) Attach(e *HashJoinV2Exec) {
	owner := s.owner
	e.ReuseHashTable = true
	e.sharedHashTable = true
	e.hashTableKept = true
	e.hashTableComplete.Store(true)
	e.hashTableContext = owner.hashTableContext
	e.hashTableMeta = owner.hashTableMeta
	e.partitionNumber = owner.partitionNumber
	e.partitionMaskOffset = owner.partitionMaskOffset
}

// Release frees the hash table. No executor probes it any more.
func (s *SharedHashTable) Release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.owner != nil {
		s.owner.ReleaseKeptHashTable()
		s.owner = nil
	}
	s.unusable = false
}

// SharedHashTables holds the shared hash tables of the inner side of one index join, by the plan ID of
// the hash join.
type SharedHashTables struct {
	tables sync.Map
}

// Get returns the shared hash table of a hash join.
func (s *SharedHashTables) Get(planID int) *SharedHashTable {
	if t, ok := s.tables.Load(planID); ok {
		return t.(*SharedHashTable)
	}
	t, _ := s.tables.LoadOrStore(planID, &SharedHashTable{})
	return t.(*SharedHashTable)
}

// Release frees all the hash tables.
func (s *SharedHashTables) Release() {
	s.tables.Range(func(_, t any) bool {
		t.(*SharedHashTable).Release()
		return true
	})
}

// SharedBuildReleaser is implemented by an IndexJoinExecutorBuilder that shares hash tables between
// the executors it builds.
type SharedBuildReleaser interface {
	ReleaseSharedBuilds()
}

func releaseSharedBuilds(builder IndexJoinExecutorBuilder) {
	if r, ok := builder.(SharedBuildReleaser); ok {
		r.ReleaseSharedBuilds()
	}
}
