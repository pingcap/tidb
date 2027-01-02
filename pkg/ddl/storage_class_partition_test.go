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

			oldDefCount := len(tbInfo.Partition.Definitions)
			require.NoError(t, CheckAndUpdateAddedPartitionDefinitions(ctx.GetExprCtx(), tbInfo, partInfo, oldDefCount))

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

	t.Run("validation failure preserves input definitions", func(t *testing.T) {
		ctx := metabuild.NewContext()
		tbInfo := buildStorageClassTableInfo(t, ctx, `create table t (id int)
partition by list (id) (partition p0 values in (1))`)
		spec := parseStorageClassAlterSpec(t, `alter table t add partition (
partition p1 values in (2 + 0), partition p2 values in (2))`)
		partInfo, err := BuildAddedPartitionInfo(ctx.GetExprCtx(), tbInfo, spec)
		require.NoError(t, err)
		requestedValue := partInfo.Definitions[0].InValues[0][0]

		err = CheckAndUpdateAddedPartitionDefinitions(ctx.GetExprCtx(), tbInfo, partInfo, len(tbInfo.Partition.Definitions))
		require.ErrorContains(t, err, "Multiple definition of same constant in list partitioning")
		require.Equal(t, [][]string{{"1"}}, tbInfo.Partition.Definitions[0].InValues)
		require.Equal(t, [][]string{{requestedValue}}, partInfo.Definitions[0].InValues)
		require.Equal(t, [][]string{{"2"}}, partInfo.Definitions[1].InValues)
	})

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

	requested := partInfo.Clone().Definitions
	original := tbInfo.Partition.Clone().Definitions
	definitions, err := checkAndNormalizeReorgPartitionDefinitions(sctx.GetExprCtx(), model.ActionReorganizePartition, tbInfo, partInfo, firstPartIdx, lastPartIdx, idMap)
	require.NoError(t, err)
	require.Equal(t, requested, partInfo.Definitions)
	require.Equal(t, original, tbInfo.Partition.Definitions)
	partInfo.Definitions = definitions
	require.Len(t, partInfo.Definitions, 2)
	require.Equal(t, "200", partInfo.Definitions[0].LessThan[0])
	require.Equal(t, model.StorageClassTierIA, partInfo.Definitions[0].StorageClassTier)
	require.Equal(t, "300", partInfo.Definitions[1].LessThan[0])
	require.Equal(t, model.StorageClassTierStandard, partInfo.Definitions[1].StorageClassTier)

	t.Run("range boundary failure preserves requested expression", func(t *testing.T) {
		spec := parseStorageClassAlterSpec(t, `alter table t reorganize partition p0 into (
partition p0 values less than (25 + 25))`)
		partInfo, err := BuildAddedPartitionInfo(ctx.GetExprCtx(), tbInfo, spec)
		require.NoError(t, err)
		requested := partInfo.Clone().Definitions
		definitions, err := checkAndNormalizeReorgPartitionDefinitions(sctx.GetExprCtx(), model.ActionReorganizePartition, tbInfo, partInfo, 0, 0, map[int]struct{}{0: {}})
		require.ErrorContains(t, err, "VALUES LESS THAN value must be strictly increasing")
		require.Nil(t, definitions)
		require.Equal(t, requested, partInfo.Definitions)
		require.Equal(t, original, tbInfo.Partition.Definitions)
	})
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
	_, err = checkAndNormalizeReorgPartitionDefinitions(sctx.GetExprCtx(), model.ActionRemovePartitioning, tbInfo, partInfo, 0, len(partNames)-1, nil)
	require.NoError(t, err)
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

func TestIntervalPartitionDefinitionsPreserveRequest(t *testing.T) {
	ctx := metabuild.NewContext()
	tbInfo := buildStorageClassTableInfo(t, ctx, `create table t (id int)
partition by range (id) (partition p0 values less than (10), partition p1 values less than (20))`)
	for _, sql := range []string{
		`alter table t last partition less than (40)`,
		`alter table t last partition less than (35)`,
	} {
		t.Run(sql, func(t *testing.T) {
			spec := parseStorageClassAlterSpec(t, sql)
			original := parseStorageClassAlterSpec(t, sql)
			first, err := BuildAddedPartitionInfo(ctx.GetExprCtx(), tbInfo, spec)
			if sql == `alter table t last partition less than (35)` {
				require.ErrorContains(t, err, "not matching FIRST + n INTERVALs")
				require.Nil(t, first)
			} else {
				require.NoError(t, err)
				require.Equal(t, []string{"30", "40"}, []string{first.Definitions[0].LessThan[0], first.Definitions[1].LessThan[0]})
			}
			require.Equal(t, original, spec)
			second, secondErr := BuildAddedPartitionInfo(ctx.GetExprCtx(), tbInfo, spec)
			require.Equal(t, first, second)
			if err != nil {
				require.EqualError(t, secondErr, err.Error())
			} else {
				require.NoError(t, secondErr)
			}
			require.Equal(t, original, spec)
		})
	}
	t.Run("existing definitions do not share append capacity", func(t *testing.T) {
		var first ast.ExprNode = ast.NewValueExpr(20, "", "")
		var last ast.ExprNode = ast.NewValueExpr(30, "", "")
		prefix := &ast.PartitionDefinition{Name: ast.NewCIStr("prefix")}
		sentinel := &ast.PartitionDefinition{Name: ast.NewCIStr("untouched")}
		backing := []*ast.PartitionDefinition{prefix, sentinel, sentinel}
		options := &ast.PartitionOptions{
			PartitionMethod: ast.PartitionMethod{
				Interval: &ast.PartitionInterval{
					IntervalExpr:  ast.PartitionIntervalExpr{Expr: ast.NewValueExpr(10, "", ""), TimeUnit: ast.TimeUnitInvalid},
					FirstRangeEnd: &first,
					LastRangeEnd:  &last,
				},
			},
			Definitions: backing[:1],
		}
		require.NoError(t, GeneratePartDefsFromInterval(ctx.GetExprCtx(), ast.AlterTablePartition, tbInfo, options))
		require.Len(t, options.Definitions, 3)
		require.Same(t, prefix, options.Definitions[0])
		require.Same(t, sentinel, backing[1])
		require.Same(t, sentinel, backing[2])
	})
}

func TestBuildIntervalPartitionInfoPreservesRequest(t *testing.T) {
	for _, tt := range []struct {
		name     string
		interval string
		wantErr  string
		bounds   []string
		names    []string
	}{
		{
			name:     "NULL and MAXVALUE partitions",
			interval: `interval (10) first partition less than (10) last partition less than (30) null partition maxvalue partition`,
			bounds:   []string{"-2147483648", "10", "20", "30", "MAXVALUE"},
		},
		{
			name: "user-defined names",
			interval: `interval (10) first partition less than (10) last partition less than (30)
(partition first_named values less than (10),
partition middle_named values less than (20), partition last_named values less than (30))`,
			bounds: []string{"10", "20", "30"},
			names:  []string{"first_named", "middle_named", "last_named"},
		},
		{
			name: "unsupported user-defined options",
			interval: `interval (10) first partition less than (10) last partition less than (30)
(partition first_named values less than (10) comment 'first',
partition middle_named values less than (20), partition last_named values less than (30))`,
			wantErr: "partition first_named does have unsupported options",
		},
		{
			name:     "unmatched endpoint",
			interval: `interval (10) first partition less than (10) last partition less than (25)`,
			wantErr:  "not matching FIRST + n INTERVALs",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := metabuild.NewContext()
			sql := `create table t (id int) partition by range columns (id) ` + tt.interval
			stmt, err := parser.New().ParseOneStmt(sql, "", "")
			require.NoError(t, err)
			original, err := parser.New().ParseOneStmt(sql, "", "")
			require.NoError(t, err)
			request := stmt.(*ast.CreateTableStmt).Partition
			for range 2 {
				tbInfo := buildStorageClassTableInfo(t, ctx, `create table t (id int)`)
				err = buildTablePartitionInfo(ctx, request, tbInfo)
				if tt.wantErr != "" {
					require.ErrorContains(t, err, tt.wantErr)
				} else {
					require.NoError(t, err)
					bounds := make([]string, 0, len(tbInfo.Partition.Definitions))
					names := make([]string, 0, len(tbInfo.Partition.Definitions))
					for _, def := range tbInfo.Partition.Definitions {
						bounds = append(bounds, def.LessThan[0])
						names = append(names, def.Name.O)
					}
					require.Equal(t, tt.bounds, bounds)
					if tt.names != nil {
						require.Equal(t, tt.names, names)
					}
				}
				require.Equal(t, original.(*ast.CreateTableStmt).Partition, request)
			}
		})
	}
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

	// A RANGE COLUMNS 'less_than' value that merely starts and ends with a
	// quote is a raw string boundary, not a SQL expression: it must be escaped
	// before comparison instead of being parsed (issue #76212). As a literal,
	// "'a' < 'b'" starts with a quote, which sorts before '0', so no partition
	// matches; evaluated as SQL it would be 1 and would match p0.
	for value, expected := range map[string]string{
		"2":            "'2'",
		"'2'":          "'2'",
		"''":           "''",
		"'o''reilly'":  "'o''reilly'",
		`'a\'b'`:       `'a\'b'`,
		"'a' < 'b'":    "'''a'' < ''b'''",
		"'o'reilly'":   "'''o''reilly'''",
		"'a' OR 'b'":   "'''a'' OR ''b'''",
		"'":            "''''",
		`'a\'`:         `'''a\\'''`,
		"MAXVALUE":     "'MAXVALUE'",
		"'MAXVALUE'":   "'MAXVALUE'",
		"2026-05-01":   "'2026-05-01'",
		"'2026-05-01'": "'2026-05-01'",
	} {
		require.Equal(t, expected, quoteStorageClassLessThanValue(value), value)
	}
	numericStringTable := buildStorageClassTableInfo(t, ctx, `create table t (c varchar(64)) partition by range columns (c) (
partition p0 values less than ('0'), partition p1 values less than ('2'))`)
	for _, lessThan := range []string{"'a' < 'b'", "'o'reilly'", "'a' OR c OR 'b'"} {
		value := lessThan
		require.Equal(t, map[string]string{"p0": std, "p1": std},
			tiers(numericStringTable, &model.StorageClassDef{Tier: ia, LessThan: &value}), lessThan)
		require.NoError(t, checkStorageClassLessThanValue(numericStringTable, lessThan), lessThan)
	}
	// Unquoted and already-quoted boundaries keep their existing meaning.
	for _, lessThan := range []string{"2", "'2'"} {
		value := lessThan
		require.Equal(t, map[string]string{"p0": ia, "p1": ia},
			tiers(numericStringTable, &model.StorageClassDef{Tier: ia, LessThan: &value}), lessThan)
	}
	escapedQuote := "'B''x'"
	require.Equal(t, map[string]string{"p0": ia, "p1": std},
		tiers(stringTable, &model.StorageClassDef{Tier: ia, LessThan: &escapedQuote}))
}
