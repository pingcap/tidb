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

package analyze

import (
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/statistics/handle/types"
	"github.com/pingcap/tidb/pkg/statistics/handle/util"
)

// Handle is the part of the stats handle that an ANALYZE statement uses. It is a set of
// stats components, so a session can use another set, for example one without a stats cache.
type Handle struct {
	util.GoroutinePool
	util.SessionPool
	types.PhysicalTableStatsGetter
	types.AnalyzeVersionChecker
	types.StatsCacheLoader
	types.StatsMetaReader
	types.AnalyzeResultSaver
	types.LockedTablesGetter
	types.PredicateColumnsGetter
	types.AnalyzeJobRecorder
	types.GlobalStatsMerger
}

// NewTableStatsVersionChecker returns a version checker that reads the cached stats from getter.
func NewTableStatsVersionChecker(getter types.NonPseudoPhysicalTableStatsGetter) types.AnalyzeVersionChecker {
	return tableStatsVersionChecker{getter: getter}
}

// tableStatsVersionChecker checks cached stats. It does not create pseudo stats on a miss, because
// missing stats match any version, as pseudo stats do.
type tableStatsVersionChecker struct {
	getter types.NonPseudoPhysicalTableStatsGetter
}

// AnalyzeVersionMatches implements types.AnalyzeVersionChecker.
func (c tableStatsVersionChecker) AnalyzeVersionMatches(physicalIDs types.PhysicalIDsOfTable, requestedVersion int) (bool, error) {
	for _, physicalID := range physicalIDs {
		tblStats, _ := c.getter.GetNonPseudoPhysicalTableStats(physicalID)
		if !statistics.AnalyzeVersionMatchesForTableStats(tblStats, requestedVersion) {
			return false, nil
		}
	}
	return true, nil
}
