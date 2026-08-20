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

package executor

import (
	"context"
	"testing"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/stretchr/testify/require"
	tikv "github.com/tikv/client-go/v2/tikv"
)

var testRebalanceCodec = tikv.NewCodecV1(tikv.ModeTxn)

func publicTable(id int64, name string) *model.TableInfo {
	return &model.TableInfo{
		ID: id, Name: pmodel.NewCIStr(name), State: model.StatePublic,
	}
}

func TestResolveRebalanceTarget_PartitionGlobalIndex(t *testing.T) {
	partitioned := publicTable(20, "pt")
	partitioned.Partition = &model.PartitionInfo{
		Enable: true,
		Definitions: []model.PartitionDefinition{
			{ID: 30, Name: pmodel.NewCIStr("p0")},
			{ID: 32, Name: pmodel.NewCIStr("p1")},
		},
	}
	partitioned.Indices = []*model.IndexInfo{{
		ID: 1, Name: pmodel.NewCIStr("g"), State: model.StatePublic, Global: true,
	}}
	is := infoschema.MockInfoSchema([]*model.TableInfo{partitioned})
	target, err := resolveRebalanceTarget(
		context.Background(), testRebalanceCodec, is, pmodel.NewCIStr("test"),
		rebalanceTargetRequest{tables: []rebalanceTableName{{
			name: pmodel.NewCIStr("pt"),
		}}},
	)
	require.NoError(t, err)
	require.Empty(t, target.affinityGroupIDs)
	require.Len(t, target.nonAffinityRanges, 3)
	require.NotEmpty(t, target.hash)
}

func TestResolveRebalanceTarget_MixedPartitionAffinity(t *testing.T) {
	tbl := publicTable(20, "pt")
	tbl.Affinity = &model.TableAffinityInfo{Level: ast.TableAffinityLevelPartition}
	tbl.Partition = &model.PartitionInfo{
		Enable:      true,
		Definitions: []model.PartitionDefinition{{ID: 30}, {ID: 31}},
	}
	tbl.Indices = []*model.IndexInfo{{State: model.StatePublic, Global: true}}
	is := infoschema.MockInfoSchema([]*model.TableInfo{tbl})
	target, err := resolveRebalanceTarget(
		context.Background(), testRebalanceCodec, is, pmodel.NewCIStr("test"),
		rebalanceTargetRequest{database: pmodel.NewCIStr("test")},
	)
	require.NoError(t, err)
	require.Len(t, target.affinityGroupIDs, 2)
	require.Len(t, target.nonAffinityRanges, 1)
}

type tableGroupInfoSchema struct {
	infoschema.InfoSchema
	group *model.TableGroupInfo
}

func (s tableGroupInfoSchema) TableGroupByTableName(
	name model.TableName,
) (*model.TableGroupInfo, bool) {
	for _, table := range s.group.Tables {
		if table == name {
			return s.group, true
		}
	}
	return nil, false
}

func TestResolveRebalanceTarget_RejectsPartialTableGroup(t *testing.T) {
	t1 := publicTable(10, "t1")
	t2 := publicTable(11, "t2")
	group := &model.TableGroupInfo{
		Name: pmodel.NewCIStr("tg"),
		Tables: []model.TableName{
			{DB: "test", Table: "t1"}, {DB: "test", Table: "t2"},
		},
		AffinityGroups: []model.AffinityGroupInfo{{
			Name: "_tidb_tg_tg",
			Tables: []model.PhysicalTableInfo{
				{TableName: model.TableName{DB: "test", Table: "t1"}, PhysicalTableID: 10},
				{TableName: model.TableName{DB: "test", Table: "t2"}, PhysicalTableID: 11},
			},
		}},
	}
	is := tableGroupInfoSchema{
		InfoSchema: infoschema.MockInfoSchema([]*model.TableInfo{t1, t2}),
		group:      group,
	}
	_, err := resolveRebalanceTarget(
		context.Background(), testRebalanceCodec, is, pmodel.NewCIStr("test"),
		rebalanceTargetRequest{tables: []rebalanceTableName{{
			name: pmodel.NewCIStr("t1"),
		}}},
	)
	require.ErrorContains(t, err, "does not fully cover")
	target, err := resolveRebalanceTarget(
		context.Background(), testRebalanceCodec, is, pmodel.NewCIStr("test"),
		rebalanceTargetRequest{tables: []rebalanceTableName{
			{name: pmodel.NewCIStr("t2")},
			{name: pmodel.NewCIStr("t1")},
		}},
	)
	require.NoError(t, err)
	require.Equal(t, []string{"_tidb_tg_tg"}, target.affinityGroupIDs)
	require.Empty(t, target.nonAffinityRanges)
}

func TestMergeRebalanceUnitsUsesKeyspaceCodec(t *testing.T) {
	codecV2, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{Id: 42})
	require.NoError(t, err)
	ranges := mergeRebalanceUnits(codecV2, []rebalanceUnit{{
		physicalID: 10, owner: "table:10",
	}})
	require.Len(t, ranges, 1)
	start, end := codecV2.EncodeRegionRange(
		tablecodec.EncodeTablePrefix(10), tablecodec.EncodeTablePrefix(11),
	)
	require.Equal(t, start, ranges[0].StartKey)
	require.Equal(t, end, ranges[0].EndKey)
}
