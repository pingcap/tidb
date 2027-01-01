// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package statistics

import (
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestCloneColAndIdxExistenceMap(t *testing.T) {
	m := NewColAndIndexExistenceMapWithoutSize()
	m.InsertCol(1, true)
	m.InsertIndex(1, true)

	m2 := m.Clone()
	require.Equal(t, m, m2)
}

type ShareMode uint8

const (
	Shared ShareMode = iota
	Cloned
)

func TestCopyAs(t *testing.T) {
	tests := []struct {
		name        string
		intent      CopyIntent
		expectCols  ShareMode
		expectIdxs  ShareMode
		expectExist ShareMode
	}{
		{"MetaOnly", MetaOnly, Shared, Shared, Shared},
		{"ColumnMapWritable", ColumnMapWritable, Cloned, Shared, Cloned},
		{"IndexMapWritable", IndexMapWritable, Shared, Cloned, Cloned},
		{"BothMapsWritable", BothMapsWritable, Cloned, Cloned, Cloned},
		{"AllDataWritable", AllDataWritable, Cloned, Cloned, Cloned},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := &Table{
				HistColl:              *NewHistColl(1, 1, 1, 1, 1),
				ColAndIdxExistenceMap: NewColAndIndexExistenceMap(1, 1),
			}

			copied := table.CopyAs(tt.intent)

			// Test columns map sharing/cloning
			copied.SetCol(1, &Column{PhysicalID: 123})
			if tt.expectCols == Shared {
				require.NotNil(t, table.GetCol(1), "shared columns: addition to copy should appear in original")
			} else {
				require.Nil(t, table.GetCol(1), "cloned columns: addition to copy should not appear in original")
			}

			// Test indices map sharing/cloning
			copied.SetIdx(1, &Index{PhysicalID: 123})
			if tt.expectIdxs == Shared {
				require.NotNil(t, table.GetIdx(1), "shared indices: addition to copy should appear in original")
			} else {
				require.Nil(t, table.GetIdx(1), "cloned indices: addition to copy should not appear in original")
			}

			// Test existence map sharing/cloning
			if tt.expectExist == Shared {
				require.Same(t, table.ColAndIdxExistenceMap, copied.ColAndIdxExistenceMap)
			} else {
				require.NotSame(t, table.ColAndIdxExistenceMap, copied.ColAndIdxExistenceMap)
			}
		})
	}
}

func TestResolveAnalyzeVersionOnTableKeepsRequestedVersion(t *testing.T) {
	tbl := &Table{
		HistColl: HistColl{
			StatsVer: Version1,
		},
		LastAnalyzeVersion: 1,
	}

	versionMatches := AnalyzeVersionMatchesForTableStats(tbl, Version2)
	require.False(t, versionMatches)
}

func TestScaledRealtimeCountOfPartialIndex(t *testing.T) {
	newHist := func(id, rows int64) *Histogram {
		hist := NewHistogram(id, rows, 0, 0, types.NewFieldType(mysql.TypeLonglong), 1, 0)
		lower, upper := types.NewIntDatum(1), types.NewIntDatum(rows)
		hist.AppendBucket(&lower, &upper, rows, 1)
		return hist
	}
	// The table had 2000 rows when it was analyzed and has 3000 now. Its partial index had 1000.
	coll := NewHistColl(1, 3000, 600, 1, 1)
	idx := &Index{
		Histogram:         *newHist(1, 1000),
		Info:              &model.IndexInfo{ID: 1, ConditionExprString: "`b` is not null"},
		StatsVer:          Version2,
		StatsLoadedStatus: NewStatsFullLoadStatus(),
	}
	coll.SetIdx(1, idx)

	// Only the partial index is loaded: there is no row count of the table at analyze
	// time, and the table's own counts must not be used for the index as they are.
	realtimeCnt, modifyCnt := coll.GetScaledRealtimeAndModifyCnt(idx)
	require.Equal(t, int64(1000), realtimeCnt)
	require.Equal(t, int64(200), modifyCnt)

	// With a column loaded, the growth of the table since it was analyzed is known.
	coll.SetCol(1, &Column{
		Histogram:         *newHist(1, 2000),
		Info:              &model.ColumnInfo{ID: 1},
		StatsVer:          Version2,
		StatsLoadedStatus: NewStatsFullLoadStatus(),
	})
	realtimeCnt, modifyCnt = coll.GetScaledRealtimeAndModifyCnt(idx)
	require.Equal(t, int64(1500), realtimeCnt)
	require.Equal(t, int64(300), modifyCnt)

	// The table has shrunk to 100 rows and only the partial index is loaded: the index can't
	// have more rows than the table. An MV index can, it has an entry for each array element.
	shrunk := NewHistColl(1, 100, 40, 1, 1)
	shrunk.SetIdx(1, idx)
	realtimeCnt, modifyCnt = shrunk.GetScaledRealtimeAndModifyCnt(idx)
	require.Equal(t, int64(100), realtimeCnt)
	require.Equal(t, int64(40), modifyCnt)
	mvIdx := &Index{
		Histogram:         *newHist(2, 1000),
		Info:              &model.IndexInfo{ID: 2, MVIndex: true},
		StatsVer:          Version2,
		StatsLoadedStatus: NewStatsFullLoadStatus(),
	}
	shrunk.SetIdx(2, mvIdx)
	realtimeCnt, modifyCnt = shrunk.GetScaledRealtimeAndModifyCnt(mvIdx)
	require.Equal(t, int64(1000), realtimeCnt)
	require.Equal(t, int64(400), modifyCnt)

	// A partial index of one row in a table that had 2000 rows and has lost one: the index
	// still has a row.
	small := NewHistColl(1, 1999, 1, 1, 1)
	oneRowIdx := &Index{
		Histogram:         *newHist(3, 1),
		Info:              &model.IndexInfo{ID: 3, ConditionExprString: "`b` is not null"},
		StatsVer:          Version2,
		StatsLoadedStatus: NewStatsFullLoadStatus(),
	}
	small.SetIdx(3, oneRowIdx)
	small.SetCol(1, &Column{
		Histogram:         *newHist(1, 2000),
		Info:              &model.ColumnInfo{ID: 1},
		StatsVer:          Version2,
		StatsLoadedStatus: NewStatsFullLoadStatus(),
	})
	realtimeCnt, _ = small.GetScaledRealtimeAndModifyCnt(oneRowIdx)
	require.Equal(t, int64(1), realtimeCnt)
}
