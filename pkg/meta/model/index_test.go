// Copyright 2024 PingCAP, Inc.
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

import (
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/model"
	_ "github.com/pingcap/tidb/pkg/parser/test_driver"
	"github.com/stretchr/testify/require"
)

func newColumnForTest(id int64, offset int) *ColumnInfo {
	return &ColumnInfo{
		ID:     id,
		Name:   model.NewCIStr(fmt.Sprintf("c_%d", id)),
		Offset: offset,
	}
}

func newIndexForTest(id int64, cols ...*ColumnInfo) *IndexInfo {
	idxCols := make([]*IndexColumn, 0, len(cols))
	for _, c := range cols {
		idxCols = append(idxCols, &IndexColumn{Offset: c.Offset, Name: c.Name})
	}
	return &IndexInfo{
		ID:      id,
		Name:    model.NewCIStr(fmt.Sprintf("i_%d", id)),
		Columns: idxCols,
	}
}

func TestIsIndexPrefixCovered(t *testing.T) {
	c0 := newColumnForTest(0, 0)
	c1 := newColumnForTest(1, 1)
	c2 := newColumnForTest(2, 2)
	c3 := newColumnForTest(3, 3)
	c4 := newColumnForTest(4, 4)

	i0 := newIndexForTest(0, c0, c1, c2)
	i1 := newIndexForTest(1, c4, c2)

	tbl := &TableInfo{
		ID:      1,
		Name:    model.NewCIStr("t"),
		Columns: []*ColumnInfo{c0, c1, c2, c3, c4},
		Indices: []*IndexInfo{i0, i1},
	}
	require.Equal(t, true, IsIndexPrefixCovered(tbl, i0, model.NewCIStr("c_0")))
	require.Equal(t, true, IsIndexPrefixCovered(tbl, i0, model.NewCIStr("c_0"), model.NewCIStr("c_1"), model.NewCIStr("c_2")))
	require.Equal(t, false, IsIndexPrefixCovered(tbl, i0, model.NewCIStr("c_1")))
	require.Equal(t, false, IsIndexPrefixCovered(tbl, i0, model.NewCIStr("c_2")))
	require.Equal(t, false, IsIndexPrefixCovered(tbl, i0, model.NewCIStr("c_1"), model.NewCIStr("c_2")))
	require.Equal(t, false, IsIndexPrefixCovered(tbl, i0, model.NewCIStr("c_0"), model.NewCIStr("c_2")))

	require.Equal(t, true, IsIndexPrefixCovered(tbl, i1, model.NewCIStr("c_4")))
	require.Equal(t, true, IsIndexPrefixCovered(tbl, i1, model.NewCIStr("c_4"), model.NewCIStr("c_2")))
	require.Equal(t, false, IsIndexPrefixCovered(tbl, i0, model.NewCIStr("c_2")))
}

func TestIsVersionedTiDBShardExprNode(t *testing.T) {
	expr, err := parseGeneratedExpr("tidb_shard(`a`, 1)")
	require.NoError(t, err)

	baseColName, ok := IsVersionedTiDBShardExprNode(expr)
	require.True(t, ok)
	require.Equal(t, model.NewCIStr("a"), baseColName)

	expr, err = parseGeneratedExpr("tidb_shard(`a`)")
	require.NoError(t, err)
	baseColName, ok = IsVersionedTiDBShardExprNode(expr)
	require.False(t, ok)
	require.Equal(t, model.CIStr{}, baseColName)
}

func TestVectorIndexDistanceMetricByFnName(t *testing.T) {
	metric, ok := IndexableFnNameToDistanceMetric[ast.VecNegativeInnerProduct]
	require.True(t, ok)
	require.Equal(t, DistanceMetricInnerProduct, metric)

	metric, ok = VectorIndexDistanceMetricByFnName(VectorIndexKindSPFresh, ast.VecNegativeInnerProduct)
	require.True(t, ok)
	require.Equal(t, DistanceMetricInnerProduct, metric)

	metric, ok = VectorIndexDistanceMetricByFnName(VectorIndexKindHNSW, ast.VecNegativeInnerProduct)
	require.False(t, ok)
	require.Equal(t, DistanceMetricInnerProduct, metric)

	metric, ok = VectorIndexDistanceMetricByFnName(VectorIndexKindHNSW, ast.VecL2Distance)
	require.True(t, ok)
	require.Equal(t, DistanceMetricL2, metric)
}

func TestParseSPFreshVectorSearchConfig(t *testing.T) {
	readOnlyFalse := false
	cases := []struct {
		name  string
		param string
		want  *SPFreshVectorSearchConfig
	}{
		{
			name:  "full_config",
			param: " search_beam_size = 64 , oversample_factor = 1.25 , read_only = true ",
			want: &SPFreshVectorSearchConfig{
				SearchBeamSize:   64,
				OversampleFactor: 1.25,
				ReadOnly:         ptr(true),
			},
		},
		{
			name:  "single_key",
			param: "read_only=false",
			want:  &SPFreshVectorSearchConfig{ReadOnly: &readOnlyFalse},
		},
		{
			name:  "empty",
			param: " ",
			want:  nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseSPFreshVectorSearchConfig(tc.param)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestParseSPFreshVectorSearchConfigRejectsInvalidInput(t *testing.T) {
	cases := []string{
		"unknown=1",
		"base_beam_size=64",
		"search_beam_size=1,SEARCH_BEAM_SIZE=2",
		"search_beam_size=0",
		"search_beam_size=4294967296",
		"oversample_factor=0.5",
		"oversample_factor=16.1",
		"oversample_factor=NaN",
		"read_only=on",
		"read_only=TRUE",
		"search_beam_size=",
		",",
	}
	for _, param := range cases {
		_, err := ParseSPFreshVectorSearchConfig(param)
		require.Error(t, err, param)
	}
}

func TestSPFreshVectorSearchConfigStringAndClone(t *testing.T) {
	cfg, err := ParseSPFreshVectorSearchConfig("read_only=false,oversample_factor=2.0,search_beam_size=128")
	require.NoError(t, err)
	require.Equal(t, "search_beam_size=128,oversample_factor=2,read_only=false", cfg.String())

	cloned := cfg.Clone()
	require.Equal(t, cfg, cloned)
	require.NotSame(t, cfg, cloned)
	require.NotSame(t, cfg.ReadOnly, cloned.ReadOnly)
}

func ptr[T any](v T) *T {
	return &v
}
