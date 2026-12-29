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

package ddl

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/meta/metabuild"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestStorageClassAddPartitionUsesCheckedDefinitions(t *testing.T) {
	tests := []struct {
		name     string
		create   string
		alter    string
		tier     string
		lessThan string
		inValue  string
	}{
		{
			name: "range expression",
			create: `create table t (id int) ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"IA", "less_than":"300"}}'
partition by range (id) (partition p0 values less than (100), partition p1 values less than (200))`,
			alter:    `alter table t add partition (partition p2 values less than (100 + 200))`,
			tier:     model.StorageClassTierIA,
			lessThan: "300",
		},
		{
			name: "list expression",
			create: `create table t (id int) ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"IA", "values_in":["4"]}}'
partition by list (id) (partition p0 values in (1, 2))`,
			alter:   `alter table t add partition (partition p1 values in (2 + 2))`,
			tier:    model.StorageClassTierIA,
			inValue: "4",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := metabuild.NewContext()
			tbInfo := buildStorageClassTableInfo(t, ctx, tt.create)
			spec := parseStorageClassAlterSpec(t, tt.alter)
			partInfo, err := BuildAddedPartitionInfo(ctx.GetExprCtx(), tbInfo, spec)
			require.NoError(t, err)

			clonedMeta := tbInfo.Clone()
			tmp := *partInfo
			oldDefCount := len(tbInfo.Partition.Definitions)
			tmp.Definitions = append(clonePartitionDefinitions(tbInfo.Partition.Definitions), tmp.Definitions...)
			clonedMeta.Partition = &tmp
			require.NoError(t, checkPartitionDefinitionConstraints(ctx.GetExprCtx(), clonedMeta))
			require.NoError(t, updatePartInfoDefinitionsFromFinalDefinitions(clonedMeta, partInfo, oldDefCount))

			require.Len(t, partInfo.Definitions, 1)
			require.Equal(t, tt.tier, partInfo.Definitions[0].StorageClassTier)
			if tt.lessThan != "" {
				require.Equal(t, tt.lessThan, partInfo.Definitions[0].LessThan[0])
			}
			if tt.inValue != "" {
				require.Equal(t, tt.inValue, partInfo.Definitions[0].InValues[0][0])
			}
		})
	}

	t.Run("alter without storage class keeps existing metadata", func(t *testing.T) {
		ctx := metabuild.NewContext()
		tbInfo := buildStorageClassTableInfo(t, ctx, `create table t (id int) ENGINE_ATTRIBUTE = '{"storage_class": "IA"}'
partition by range (id) (partition p0 values less than (100), partition p1 values less than (200))`)
		require.Equal(t, model.StorageClassTierIA, tbInfo.StorageClassTier)
		require.Len(t, tbInfo.Partition.Definitions, 2)
		require.Equal(t, model.StorageClassTierIA, tbInfo.Partition.Definitions[0].StorageClassTier)
		require.Equal(t, model.StorageClassTierIA, tbInfo.Partition.Definitions[1].StorageClassTier)

		tbInfo.EngineAttribute = `{"future_field":true}`
		require.NoError(t, onAlterTableStorageClassSettings(nil, tbInfo))
		require.Equal(t, model.StorageClassTierIA, tbInfo.StorageClassTier)
		require.Equal(t, model.StorageClassTierIA, tbInfo.Partition.Definitions[0].StorageClassTier)
		require.Equal(t, model.StorageClassTierIA, tbInfo.Partition.Definitions[1].StorageClassTier)
	})
}

func TestStorageClassReorganizePartitionUsesCheckedDefinitions(t *testing.T) {
	sctx := mock.NewContext()
	ctx := NewMetaBuildContextWithSctx(sctx)
	tbInfo := buildStorageClassTableInfo(t, ctx, `create table t (id int) ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"IA", "less_than":"200"}}'
partition by range (id) (partition p0 values less than (100), partition p1 values less than (300))`)
	spec := parseStorageClassAlterSpec(t, `alter table t reorganize partition p1 into (
partition p1 values less than (100 + 100),
partition p2 values less than (300))`)
	partInfo, err := BuildAddedPartitionInfo(ctx.GetExprCtx(), tbInfo, spec)
	require.NoError(t, err)
	partNames := make([]string, 0, len(spec.PartitionNames))
	for _, name := range spec.PartitionNames {
		partNames = append(partNames, name.L)
	}
	firstPartIdx, lastPartIdx, idMap, err := getReplacedPartitionIDs(partNames, tbInfo.Partition)
	require.NoError(t, err)

	require.NoError(t, checkReorgPartitionDefs(sctx, model.ActionReorganizePartition, tbInfo, partInfo, firstPartIdx, lastPartIdx, idMap))
	require.Len(t, partInfo.Definitions, 2)
	require.Equal(t, "200", partInfo.Definitions[0].LessThan[0])
	require.Equal(t, model.StorageClassTierIA, partInfo.Definitions[0].StorageClassTier)
	require.Equal(t, "300", partInfo.Definitions[1].LessThan[0])
	require.Equal(t, model.StorageClassTierStandard, partInfo.Definitions[1].StorageClassTier)
}

func TestStorageClassRemovePartitioningIgnoresPartitionScopes(t *testing.T) {
	sctx := mock.NewContext()
	ctx := NewMetaBuildContextWithSctx(sctx)
	tbInfo := buildStorageClassTableInfo(t, ctx, `create table t (id int) ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"IA", "less_than":"200"}}'
partition by range (id) (partition p0 values less than (100), partition p1 values less than (200))`)
	partNames := make([]string, 0, len(tbInfo.Partition.Definitions))
	for _, def := range tbInfo.Partition.Definitions {
		partNames = append(partNames, def.Name.L)
	}

	meta := tbInfo.Clone()
	meta.Partition.Type = ast.PartitionTypeNone
	spec := &ast.AlterTableSpec{
		Tp: ast.AlterTableRemovePartitioning,
		PartDefinitions: []*ast.PartitionDefinition{{
			Name: ast.NewCIStr("CollapsedPartitions"),
		}},
	}
	partInfo, err := BuildAddedPartitionInfo(ctx.GetExprCtx(), meta, spec)
	require.NoError(t, err)
	require.NoError(t, checkReorgPartitionDefs(sctx, model.ActionRemovePartitioning, tbInfo, partInfo, 0, len(partNames)-1, nil))
}

func buildStorageClassTableInfo(t testing.TB, ctx *metabuild.Context, sql string) *model.TableInfo {
	stmt, err := parser.New().ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	createStmt, ok := stmt.(*ast.CreateTableStmt)
	require.True(t, ok)
	tbInfo, err := BuildTableInfoFromAST(ctx, createStmt)
	require.NoError(t, err)
	return tbInfo
}

func parseStorageClassAlterSpec(t *testing.T, sql string) *ast.AlterTableSpec {
	stmt, err := parser.New().ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	alterStmt, ok := stmt.(*ast.AlterTableStmt)
	require.True(t, ok)
	require.Len(t, alterStmt.Specs, 1)
	return alterStmt.Specs[0]
}

// A partition listed in names_in keeps that rule even when a range selector
// listed earlier also matches it (https://github.com/pingcap/tidb/issues/73219).
func TestStorageClassNamesInOverridesRangeSelectors(t *testing.T) {
	ctx := metabuild.NewContext()
	tiers := func(tbInfo *model.TableInfo, defs ...*model.StorageClassDef) map[string]string {
		require.NoError(t, BuildStorageClassForPartitions(tbInfo.Partition.Definitions, tbInfo, &model.StorageClassSettings{Defs: defs}))
		result := make(map[string]string)
		for _, part := range tbInfo.Partition.Definitions {
			result[part.Name.L] = part.StorageClassTier
		}
		return result
	}
	ia, std := model.StorageClassTierIA, model.StorageClassTierStandard
	lessThan := "200"

	rangeTable := buildStorageClassTableInfo(t, ctx, `create table t (id int) partition by range (id) (
partition part1 values less than (100), partition part2 values less than (200), partition part3 values less than (1000))`)
	require.Equal(t, map[string]string{"part1": std, "part2": ia, "part3": std}, tiers(rangeTable,
		&model.StorageClassDef{Tier: ia, LessThan: &lessThan},
		&model.StorageClassDef{Tier: std, NamesIn: []string{"part1"}}))
	require.Equal(t, map[string]string{"part1": std, "part2": ia, "part3": std}, tiers(rangeTable,
		&model.StorageClassDef{Tier: std, NamesIn: []string{"part1"}},
		&model.StorageClassDef{Tier: ia, LessThan: &lessThan}))

	listTable := buildStorageClassTableInfo(t, ctx, `create table t (id int) partition by list (id) (
partition p0 values in (1, 2), partition p1 values in (3, 4))`)
	require.Equal(t, map[string]string{"p0": std, "p1": ia}, tiers(listTable,
		&model.StorageClassDef{Tier: ia, ValuesIn: []string{"2", "4"}},
		&model.StorageClassDef{Tier: std, NamesIn: []string{"p0"}}))

	// A new rule with an invalid less_than is rejected even when no partition
	// reaches it, but a stored one does not fail partition maintenance, such as
	// ADD PARTITION on a table an older version accepted.
	invalid := "abc"
	maxValue := "MAXVALUE"
	oneRange := buildStorageClassTableInfo(t, ctx, `create table t (id int) partition by range (id) (partition p0 values less than (100))`)
	require.Equal(t, map[string]string{"p0": std}, tiers(oneRange,
		&model.StorageClassDef{Tier: std, LessThan: &maxValue}, &model.StorageClassDef{Tier: ia, LessThan: &invalid}))
	require.ErrorContains(t, checkStorageClassLessThanPartitionKey(
		`{"storage_class": [{"tier": "STANDARD", "less_than": "MAXVALUE"}, {"tier": "IA", "less_than": "abc"}]}`, oneRange),
		"invalid 'less_than' value")
	dateTable := buildStorageClassTableInfo(t, ctx, `create table t (d date) partition by range columns (d) (partition p0 values less than ('2020-01-01'))`)
	require.Equal(t, map[string]string{"p0": std}, tiers(dateTable,
		&model.StorageClassDef{Tier: std, NamesIn: []string{"p0"}}, &model.StorageClassDef{Tier: ia, LessThan: &invalid}))
	require.ErrorContains(t, checkStorageClassLessThanPartitionKey(
		`{"storage_class": [{"tier": "STANDARD", "names_in": ["p0"]}, {"tier": "IA", "less_than": "abc"}]}`, dateTable),
		"invalid 'less_than' value")
	// DEFAULT is a plain string on a string RANGE COLUMNS key.
	defaultValue := "DEFAULT"
	stringTable := buildStorageClassTableInfo(t, ctx, `create table t (c varchar(20)) partition by range columns (c) (
partition p0 values less than ('A'), partition p1 values less than ('Z'))`)
	require.Equal(t, map[string]string{"p0": ia, "p1": std}, tiers(stringTable, &model.StorageClassDef{Tier: ia, LessThan: &defaultValue}))
	// A stored value that starts with INTERVAL is a plain string on a string key,
	// as in older versions, but a new rule with it is rejected.
	intervalString := "INTERVAL Z"
	require.Equal(t, map[string]string{"p0": ia, "p1": std}, tiers(stringTable, &model.StorageClassDef{Tier: ia, LessThan: &intervalString}))
	require.Error(t, checkStorageClassLessThanPartitionKey(`{"storage_class": {"tier": "IA", "less_than": "INTERVAL Z"}}`, stringTable))
	require.Error(t, checkStorageClassLessThanPartitionKey(`{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}`, stringTable))
	// ALTER TABLE ... PARTITION BY checks the rules only when the key changes, so
	// re-splitting a table with a rule an older version stored keeps working.
	resplit := buildStorageClassTableInfo(t, ctx, `create table t (id int) partition by range (id) (
partition p0 values less than (100), partition p1 values less than (200))`)
	resplit.EngineAttribute = `{"storage_class": [{"tier": "STANDARD", "less_than": "MAXVALUE"}, {"tier": "IA", "less_than": "abc"}]}`
	require.NoError(t, checkStorageClassRulesForNewPartitionKey(context.Background(), oneRange, resplit))
	plain := resplit.Clone()
	plain.Partition = nil
	require.ErrorContains(t, checkStorageClassRulesForNewPartitionKey(context.Background(), plain, resplit), "invalid 'less_than' value")
	// A valid interval stored on a string key is a string boundary too.
	interval := "INTERVAL 3 YEAR"
	require.Equal(t, map[string]string{"p0": ia, "p1": std}, tiers(stringTable, &model.StorageClassDef{Tier: ia, LessThan: &interval}))
	// An interval the key cannot use fails only when a partition reaches it, as
	// a literal does, so a stored rule that names_in masks keeps working.
	require.Equal(t, map[string]string{"part1": std, "part2": std, "part3": std}, tiers(rangeTable,
		&model.StorageClassDef{Tier: std, NamesIn: []string{"part1", "part2", "part3"}}, &model.StorageClassDef{Tier: ia, LessThan: &interval}))
	require.ErrorContains(t, BuildStorageClassForPartitions(rangeTable.Partition.Definitions, rangeTable,
		&model.StorageClassSettings{Defs: []*model.StorageClassDef{{Tier: ia, LessThan: &interval}}}), "interval only supports")
}
