// Copyright 2021 PingCAP, Inc.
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

package util_test

import (
	"testing"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/coretestsdk"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/stretchr/testify/require"
)

func TestCompareCol2Len(t *testing.T) {
	tests := []struct {
		c1         util.Col2Len
		c2         util.Col2Len
		res        int
		comparable bool
	}{
		{
			c1:         util.Col2Len{1: -1, 2: -1, 3: -1},
			c2:         util.Col2Len{1: -1, 2: 10},
			res:        1,
			comparable: true,
		},
		{
			c1:         util.Col2Len{1: 5},
			c2:         util.Col2Len{1: 10, 2: -1},
			res:        -1,
			comparable: true,
		},
		{
			c1:         util.Col2Len{1: -1, 2: -1},
			c2:         util.Col2Len{1: -1, 2: 5, 3: -1},
			res:        -1,
			comparable: false,
		},
		{
			c1:         util.Col2Len{1: -1, 2: 10},
			c2:         util.Col2Len{1: -1, 2: 5, 3: -1},
			res:        -1,
			comparable: false,
		},
		{
			c1:         util.Col2Len{1: -1, 2: 10},
			c2:         util.Col2Len{1: -1, 2: 10},
			res:        0,
			comparable: true,
		},
		{
			c1:         util.Col2Len{1: -1, 2: -1},
			c2:         util.Col2Len{1: -1, 2: 10},
			res:        -1,
			comparable: false,
		},
	}
	for _, tt := range tests {
		res, comparable1 := util.CompareCol2Len(tt.c1, tt.c2)
		require.Equal(t, tt.res, res)
		require.Equal(t, tt.comparable, comparable1)
	}
}

func TestOnlyPointRange(t *testing.T) {
	sctx := coretestsdk.MockContext()
	defer func() {
		do := domain.GetDomain(sctx)
		do.StatsHandle().Close()
	}()
	nullDatum := types.MinNotNullDatum()
	nullDatum.SetNull()
	nullPointRange := ranger.Range{
		LowVal:    []types.Datum{*nullDatum.Clone()},
		HighVal:   []types.Datum{*nullDatum.Clone()},
		Collators: collate.GetBinaryCollatorSlice(1),
	}
	onePointRange := ranger.Range{
		LowVal:    []types.Datum{types.NewIntDatum(1)},
		HighVal:   []types.Datum{types.NewIntDatum(1)},
		Collators: collate.GetBinaryCollatorSlice(1),
	}
	one2TwoRange := ranger.Range{
		LowVal:    []types.Datum{types.NewIntDatum(1)},
		HighVal:   []types.Datum{types.NewIntDatum(2)},
		Collators: collate.GetBinaryCollatorSlice(1),
	}

	tc := sctx.GetSessionVars().StmtCtx.TypeCtx()
	intHandlePath := &util.AccessPath{IsIntHandlePath: true}
	intHandlePath.Ranges = []*ranger.Range{&nullPointRange, &onePointRange}
	require.True(t, intHandlePath.OnlyPointRange(tc, nil))
	intHandlePath.Ranges = []*ranger.Range{&onePointRange, &one2TwoRange}
	require.False(t, intHandlePath.OnlyPointRange(tc, nil))

	indexPath := &util.AccessPath{Index: &model.IndexInfo{Columns: make([]*model.IndexColumn, 1)}}
	indexPath.Ranges = []*ranger.Range{&onePointRange}
	require.True(t, indexPath.OnlyPointRange(tc, nil))
	indexPath.Ranges = []*ranger.Range{&nullPointRange, &onePointRange}
	require.False(t, indexPath.OnlyPointRange(tc, nil))
	indexPath.Ranges = []*ranger.Range{&onePointRange, &one2TwoRange}
	require.False(t, indexPath.OnlyPointRange(tc, nil))

	indexPath.Index.Columns = make([]*model.IndexColumn, 2)
	indexPath.Ranges = []*ranger.Range{&onePointRange}
	require.False(t, indexPath.OnlyPointRange(tc, nil))

	// The attached columnar index has one column, but the table range is
	// encoded by a two-column clustered primary key.
	primary := &model.IndexInfo{Primary: true, Unique: true, Columns: make([]*model.IndexColumn, 2)}
	tblInfo := &model.TableInfo{IsCommonHandle: true, Indices: []*model.IndexInfo{primary}}
	path := &util.AccessPath{
		IsCommonHandlePath: true,
		Index:              &model.IndexInfo{Columns: make([]*model.IndexColumn, 1), FullTextInfo: &model.FullTextIndexInfo{}},
		Ranges:             []*ranger.Range{&onePointRange},
	}
	require.False(t, path.OnlyPointRange(tc, tblInfo))
	point := &ranger.Range{
		LowVal: types.MakeDatums(1, 10), HighVal: types.MakeDatums(1, 10),
		Collators: collate.GetBinaryCollatorSlice(2),
	}
	path.Ranges = []*ranger.Range{point}
	require.True(t, path.OnlyPointRange(tc, tblInfo))
	path.Ranges = append(path.Ranges, &onePointRange)
	require.False(t, path.OnlyPointRange(tc, tblInfo))
}
