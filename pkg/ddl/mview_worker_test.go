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
	"encoding/json"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	parser_types "github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestInitCreateMaterializedViewBuildSessionAppliesDefinitionDivPrecisionIncrement(t *testing.T) {
	sessCtx := mock.NewContext()
	sessVars := sessCtx.GetSessionVars()
	sessVars.DivPrecisionIncrement = 2
	sessVars.CurrentDB = "before"
	job := &model.Job{
		ReorgMeta: &model.DDLReorgMeta{
			SQLMode:           mysql.ModePadCharToFullLength,
			Location:          &model.TimeZoneLocation{Name: "UTC"},
			ResourceGroupName: "rg1",
		},
	}
	mviewTableInfo := &model.TableInfo{
		MaterializedView: &model.MaterializedViewInfo{
			DefinitionDivPrecisionIncrement: 9,
			DefinitionSQLMode:               job.ReorgMeta.SQLMode,
			DefinitionTimeZone:              job.ReorgMeta.Location.Clone(),
		},
	}
	// The submitter has loaded the global variables that track and spill the
	// memory of aggregations, while the internal session has not.
	submitter := mock.NewContext().GetSessionVars()
	submitter.TrackAggregateMemoryUsage, submitter.EnableParallelHashaggSpill = true, true
	AddMViewExecutionSessionVarsToJob(job, submitter)
	sessVars.TrackAggregateMemoryUsage, sessVars.EnableParallelHashaggSpill = false, false
	sessionVar := func(name string) string {
		value, err := sessVars.GetSessionOrGlobalSystemVar(context.Background(), name)
		require.NoError(t, err)
		return value
	}

	names := []string{vardef.DivPrecisionIncrement, vardef.SQLModeVar, vardef.TimeZone}
	before := make(map[string]string, len(names))
	for _, name := range names {
		before[name] = sessionVar(name)
	}
	sqlMode := sessVars.SQLMode
	originalInMViewMaintenance := sessVars.InMViewMaintenance

	restore, err := initCreateMaterializedViewBuildSession(sessCtx, job, mviewTableInfo, "test")
	require.NoError(t, err)
	require.True(t, sessVars.InMViewMaintenance)
	require.Equal(t, 9, sessVars.DivPrecisionIncrement)
	require.Equal(t, "test", sessVars.CurrentDB)
	require.Equal(t, "9", sessionVar(vardef.DivPrecisionIncrement))
	require.Equal(t, "PAD_CHAR_TO_FULL_LENGTH", sessionVar(vardef.SQLModeVar))
	require.Equal(t, "UTC", sessionVar(vardef.TimeZone))
	require.Equal(t, "rg1", sessVars.ResourceGroupName)
	require.True(t, sessVars.TrackAggregateMemoryUsage)
	require.True(t, sessVars.EnableParallelHashaggSpill)
	require.Equal(t, vardef.On, sessionVar(vardef.TiDBTrackAggregateMemoryUsage))
	require.Equal(t, vardef.On, sessionVar(vardef.TiDBEnableParallelHashaggSpill))

	restore()
	require.Equal(t, originalInMViewMaintenance, sessVars.InMViewMaintenance)
	require.Equal(t, 2, sessVars.DivPrecisionIncrement)
	require.Equal(t, "before", sessVars.CurrentDB)
	require.Equal(t, sqlMode, sessVars.SQLMode)
	require.Equal(t, "default", sessVars.ResourceGroupName)
	require.False(t, sessVars.TrackAggregateMemoryUsage)
	require.False(t, sessVars.EnableParallelHashaggSpill)
	// Restore the original cached values independently of the session fields.
	for _, name := range names {
		require.Equal(t, before[name], sessionVar(name))
	}

	// Synchronize the cached value even when the field already matches the definition.
	sessCtx = mock.NewContext()
	sessVars = sessCtx.GetSessionVars()
	require.NoError(t, sessVars.SetSystemVar(vardef.DivPrecisionIncrement, "4"))
	sessVars.DivPrecisionIncrement = 9
	restore, err = initCreateMaterializedViewBuildSession(sessCtx, &model.Job{ReorgMeta: job.ReorgMeta}, mviewTableInfo, "test")
	require.NoError(t, err)
	require.Equal(t, "9", sessionVar(vardef.DivPrecisionIncrement))
	restore()
	require.Equal(t, 9, sessVars.DivPrecisionIncrement)
	require.Equal(t, "4", sessionVar(vardef.DivPrecisionIncrement))

	// The variables are restored even if the session has not read them before.
	sessCtx = mock.NewContext()
	sessVars = sessCtx.GetSessionVars()
	restore, err = initCreateMaterializedViewBuildSession(sessCtx, job, mviewTableInfo, "test")
	require.NoError(t, err)
	restore()
	defaultVars := mock.NewContext().GetSessionVars()
	for _, name := range names {
		value, err := defaultVars.GetSessionOrGlobalSystemVar(context.Background(), name)
		require.NoError(t, err)
		require.Equal(t, value, sessionVar(name))
	}
	require.Equal(t, defaultVars.SQLMode, sessVars.SQLMode)
	require.Equal(t, defaultVars.DivPrecisionIncrement, sessVars.DivPrecisionIncrement)
}

func TestInitCreateMaterializedViewBuildSessionReadOnlyAuthorization(t *testing.T) {
	for _, tc := range []struct {
		name, authorizedSchema, wantError string
		invalidTimeZone                   bool
		legacyCodec                       bool
		version                           model.JobVersion
	}{
		{name: "Authorized", authorizedSchema: "test"},
		{name: "LegacyOwnerRoundTripV1", authorizedSchema: "test", legacyCodec: true, version: model.JobVersion1},
		{name: "LegacyOwnerRoundTripV2", authorizedSchema: "test", legacyCodec: true, version: model.JobVersion2},
		{name: "MissingAuthorization"},
		{name: "LegacyOwnerMissingAuthorization", legacyCodec: true},
		{name: "DifferentSchema", authorizedSchema: "other", wantError: "read-only authorization does not match job schema"},
		{name: "LegacyOwnerDifferentSchema", authorizedSchema: "other", legacyCodec: true, wantError: "read-only authorization does not match job schema"},
		{name: "InitializationFailure", authorizedSchema: "test", invalidTimeZone: true, wantError: "invalid definition timezone"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sessCtx := mock.NewContext()
			defer privilege.WithInternalSchemaReadOnlyBypass(sessCtx, "previous")()
			job := &model.Job{
				Version:     tc.version,
				SchemaName:  "test",
				SessionVars: map[string]string{mviewBuildReadOnlySchemaKey: tc.authorizedSchema},
				ReorgMeta:   &model.DDLReorgMeta{},
			}
			mviewTableInfo := &model.TableInfo{MaterializedView: &model.MaterializedViewInfo{
				DefinitionDivPrecisionIncrement: 4,
				DefinitionTimeZone:              model.TimeZoneLocation{Name: "UTC"},
			}}
			if tc.invalidTimeZone {
				mviewTableInfo.MaterializedView.DefinitionTimeZone.Name = "invalid"
			}
			if tc.legacyCodec {
				// The pre-fix owner knows these fields, but drops unknown top-level fields.
				var legacyJob struct {
					Version     model.JobVersion    `json:"version"`
					SchemaName  string              `json:"schema_name"`
					ReorgMeta   *model.DDLReorgMeta `json:"reorg_meta"`
					SessionVars map[string]string   `json:"session_vars,omitempty"`
				}
				data, err := job.Encode(false)
				require.NoError(t, err)
				require.NoError(t, json.Unmarshal(data, &legacyJob))
				data, err = json.Marshal(legacyJob)
				require.NoError(t, err)
				job = &model.Job{}
				require.NoError(t, job.Decode(data))
				require.Equal(t, tc.version, job.Version)
			}
			restore, err := initCreateMaterializedViewBuildSession(sessCtx, job, mviewTableInfo, "test")
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Nil(t, restore)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.authorizedSchema == "test", privilege.CanWriteReadOnlySchema(sessCtx, "test"))
				require.False(t, privilege.CanWriteReadOnlySchema(sessCtx, "other"))
				restore()
			}
			require.False(t, privilege.CanWriteReadOnlySchema(sessCtx, "test"))
			require.True(t, privilege.CanWriteReadOnlySchema(sessCtx, "previous"))
		})
	}
}

func TestAnalyzeMVColumnUsageGroupKeys(t *testing.T) {
	oldCol := &model.ColumnInfo{Name: ast.NewCIStr("a"), FieldType: *parser_types.NewFieldType(mysql.TypeLong)}
	oldCol.AddFlag(mysql.NotNullFlag)
	newCol := oldCol.Clone()
	newCol.DelFlag(mysql.NotNullFlag)
	for _, sql := range []string{
		"select a as k, count(1) from t group by k",
		"select a, count(1) from t group by 1",
		"select a, count(c), count(1) from t where b > 0 and a > 0 group by a",
	} {
		sel, err := parseSelectFromSQL(sql, 0)
		require.NoError(t, err)
		checker := mvExprChangeChecker{changes: map[string]*mvColumnChange{"a": {oldCol: oldCol, newCol: newCol}}}
		require.ErrorContains(t, checker.checkSelect(sel), "nullability of group keys", sql)
	}
}

func TestAnalyzeMVColumnUsageScalarExpressions(t *testing.T) {
	const query = "select a, count(c), count(1) from t where b > 0 and a > 0 group by a"
	// Exercise expression positions independently of CREATE MV's current syntax restrictions.
	const expressions = "select sum(abs(b)), count(1) from t where c > 0 and d > '0' group by length(a)"
	for _, tc := range []struct {
		name      string
		sql       string
		columns   []string
		affected  bool
		rejectCol string
	}{
		{"unreferenced", query, []string{"unused"}, false, ""},
		{"filter", query, []string{"b"}, true, ""},
		{"aggregate", query, []string{"c"}, true, ""},
		{"multiple_columns", query, []string{"a", "b", "c"}, true, ""},
		{"group_expression", expressions, []string{"a"}, true, "a"},
		{"aggregate_expression", expressions, []string{"b"}, true, "b"},
		{"unrelated_expressions", expressions, []string{"c"}, true, ""},
		{"mixed_comparisons", expressions, []string{"c", "d"}, true, "c, d"},
		{"null_predicates", "select count(1) from t where (a) is null or b is not null group by k", []string{"a", "b"}, true, ""},
		{"null_expression", "select count(1) from t where abs(b) is null group by k", []string{"b"}, true, "b"},
		{"signed_literals", "select count(1) from t where b > -1 and +(2) >= b group by k", []string{"b"}, true, ""},
		{"integer_limits", "select count(1) from t where -9223372036854775808 <= b and b < +18446744073709551615 group by k", []string{"b"}, true, ""},
		{"negative_overflow", "select count(1) from t where b > -9223372036854775809 group by k", []string{"b"}, true, "b"},
		{"signed_decimal", "select count(1) from t where b > -1.5 group by k", []string{"b"}, true, "b"},
		{"negated_column", "select count(1) from t where -b > 0 group by k", []string{"b"}, true, "b"},
		{"signed_expression", "select count(1) from t where b > -(1 + 2) group by k", []string{"b"}, true, ""},
		{"column_comparison", "select count(1) from t where a > b group by k", []string{"b"}, true, ""},
		{"nested_arithmetic", "select count(1) from t where abs(a + b) - (a * b) > 0 group by k", []string{"a", "b"}, true, ""},
		{"unsupported_child", "select count(1) from t where a + abs(b) > 0 group by k", []string{"a", "b"}, true, "a, b"},
		{"unrelated_child", "select count(1) from t where a + abs(b) > 0 group by k", []string{"a"}, true, ""},
		{"bare_predicate", "select count(1) from t where b group by k", []string{"b"}, true, "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sel, err := parseSelectFromSQL(tc.sql, 0)
			require.NoError(t, err)
			base := &model.TableInfo{Name: ast.NewCIStr("t")}
			for i, name := range []string{"a", "b", "c", "d", "k", "unused"} {
				base.Columns = append(base.Columns, &model.ColumnInfo{
					ID: int64(i + 1), Offset: i, State: model.StatePublic, Name: ast.NewCIStr(name),
					FieldType: *parser_types.NewFieldType(mysql.TypeLong),
				})
			}
			changes := make(map[string]*mvColumnChange, len(tc.columns))
			for _, name := range tc.columns {
				col := model.FindColumnInfo(base.Columns, name)
				changes[name] = &mvColumnChange{oldCol: col.Clone(), newCol: col}
				col.FieldType = *parser_types.NewFieldType(mysql.TypeLonglong)
			}
			checker := mvExprChangeChecker{changes: changes, op: "MODIFY COLUMN", viewName: "mv"}
			err = checker.checkSelect(sel)
			if err == nil {
				err = checker.checkPredicate(mock.NewContext(), &ast.TableName{Name: base.Name}, base, sel)
			}
			if tc.rejectCol != "" {
				require.ErrorContains(t, err, "on column "+tc.rejectCol+" may change")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.affected, checker.affected)
		})
	}
}

func TestFieldTypeForMVRelatedColumnClearsBaseOnlyFlags(t *testing.T) {
	oldRelatedFT := parser_types.NewFieldType(mysql.TypeLong)
	oldRelatedFT.AddFlag(mysql.UniqueKeyFlag)
	oldRelatedCol := &model.ColumnInfo{FieldType: *oldRelatedFT}

	baseNewFT := parser_types.NewFieldType(mysql.TypeLonglong)
	baseNewFT.AddFlag(mysql.NotNullFlag | mysql.AutoIncrementFlag | mysql.OnUpdateNowFlag |
		mysql.PreventNullInsertFlag | mysql.GeneratedColumnFlag | mysql.PriKeyFlag)
	baseNewCol := &model.ColumnInfo{FieldType: *baseNewFT}

	newFieldType := fieldTypeForMVRelatedColumn(oldRelatedCol, baseNewCol)
	require.True(t, mysql.HasNotNullFlag(newFieldType.GetFlag()))
	require.True(t, mysql.HasUniKeyFlag(newFieldType.GetFlag()))
	require.False(t, mysql.HasPriKeyFlag(newFieldType.GetFlag()))
	require.False(t, mysql.HasAutoIncrementFlag(newFieldType.GetFlag()))
	require.False(t, mysql.HasOnUpdateNowFlag(newFieldType.GetFlag()))
	require.False(t, mysql.HasPreventNullInsertFlag(newFieldType.GetFlag()))
	require.Zero(t, newFieldType.GetFlag()&mysql.GeneratedColumnFlag)
}

func TestUpdateMaterializedViewBaseInfoOnCreateMissingBaseTable(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	err = kv.RunInNewTxn(context.Background(), store, true, func(_ context.Context, txn kv.Transaction) error {
		metaMut := meta.NewMutator(txn)
		require.NoError(t, metaMut.CreateDatabase(&model.DBInfo{ID: 1, Name: ast.NewCIStr("test")}))

		job := &model.Job{SchemaID: 1, State: model.JobStateRunning}
		createdTable := &model.TableInfo{
			ID:               2,
			MaterializedView: &model.MaterializedViewInfo{BaseTableIDs: []int64{3}},
		}
		_, err := updateMaterializedViewBaseInfoOnCreate(&jobContext{metaMut: metaMut}, job, createdTable)
		require.Error(t, err)
		require.True(t, infoschema.ErrTableNotExists.Equal(err))
		require.Equal(t, model.JobStateCancelled, job.State)
		return nil
	})
	require.NoError(t, err)
}

func TestGetTableInfoAndCancelNonExistJob(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	err = kv.RunInNewTxn(context.Background(), store, true, func(_ context.Context, txn kv.Transaction) error {
		metaMut := meta.NewMutator(txn)
		require.NoError(t, metaMut.CreateDatabase(&model.DBInfo{ID: 1, Name: ast.NewCIStr("test")}))

		for _, tc := range []struct {
			name     string
			tableID  int64
			schemaID int64
		}{
			{name: "missing table", tableID: 2, schemaID: 1},
			{name: "missing database", tableID: 2, schemaID: 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				job := &model.Job{State: model.JobStateRunning}
				_, err := getTableInfoAndCancelNonExistJob(metaMut, job, tc.tableID, tc.schemaID)
				require.Error(t, err)
				require.Equal(t, model.JobStateCancelled, job.State)
			})
		}
		return nil
	})
	require.NoError(t, err)
}

func TestUpdateMaterializedViewBaseInfoOnDropPropagatesGetTableError(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	err = kv.RunInNewTxn(context.Background(), store, true, func(_ context.Context, txn kv.Transaction) error {
		metaMut := meta.NewMutator(txn)
		job := &model.Job{SchemaID: 1}
		droppingTable := &model.TableInfo{
			ID: 2,
			MaterializedView: &model.MaterializedViewInfo{
				BaseTableIDs: []int64{3},
			},
		}

		_, err := updateMaterializedViewBaseInfoOnDrop(&jobContext{metaMut: metaMut}, job, droppingTable)
		require.Error(t, err)
		require.True(t, meta.ErrDBNotExists.Equal(err))
		return nil
	})
	require.NoError(t, err)
}

func TestUpdateMaterializedViewBaseInfoOnDropWithoutBaseTables(t *testing.T) {
	droppingTable := &model.TableInfo{
		ID:               2,
		MaterializedView: &model.MaterializedViewInfo{},
	}

	extraInfos, err := updateMaterializedViewBaseInfoOnDrop(&jobContext{}, &model.Job{TableID: droppingTable.ID}, droppingTable)
	require.NoError(t, err)
	require.Empty(t, extraInfos)
}

func TestBuildMViewRefreshOutOfPlaceCutoverInvolvingSchemaInfo(t *testing.T) {
	base := &model.TableInfo{
		ID:   1,
		Name: ast.NewCIStr("base"),
		MaterializedViewBase: &model.MaterializedViewBaseInfo{
			MLogID:   2,
			MViewIDs: []int64{3},
		},
	}
	mlog := &model.TableInfo{
		ID:   2,
		Name: ast.NewCIStr("$mlog$base"),
		MaterializedViewLog: &model.MaterializedViewLogInfo{
			BaseTableID:       base.ID,
			DependentMViewIDs: []int64{3},
		},
	}
	oldMView := &model.TableInfo{
		ID:   3,
		Name: ast.NewCIStr("mv"),
		MaterializedView: &model.MaterializedViewInfo{
			BaseTableIDs: []int64{base.ID},
		},
	}
	shadow := &model.TableInfo{
		ID:   4,
		Name: ast.NewCIStr("__mv_shadow"),
		MaterializedViewShadow: &model.MaterializedViewShadowInfo{
			SourceMViewID: oldMView.ID,
		},
	}
	is := infoschema.MockInfoSchema([]*model.TableInfo{base, mlog, oldMView, shadow})

	involving, err := buildMViewRefreshOutOfPlaceCutoverInvolvingSchemaInfo(
		context.Background(), is, ast.NewCIStr("test"), oldMView.ID, shadow.ID,
	)
	require.NoError(t, err)
	require.Equal(t, []model.InvolvingSchemaInfo{
		{Database: "test", Table: "mv", Mode: model.ExclusiveInvolving},
		{Database: "test", Table: "base", Mode: model.ExclusiveInvolving},
		{Database: "test", Table: "__mv_shadow", Mode: model.ExclusiveInvolving},
		{Database: "test", Table: "$mlog$base", Mode: model.ExclusiveInvolving},
	}, involving)

	// A MLog that does not list the old MV is unrelated to this cutover and is
	// intentionally omitted from the involving-schema lock set.
	mlog.MaterializedViewLog.DependentMViewIDs = nil
	involving, err = buildMViewRefreshOutOfPlaceCutoverInvolvingSchemaInfo(
		context.Background(), is, ast.NewCIStr("test"), oldMView.ID, shadow.ID,
	)
	require.NoError(t, err)
	require.Len(t, involving, 3)
	require.NotContains(t, involving, model.InvolvingSchemaInfo{Database: "test", Table: "$mlog$base", Mode: model.ExclusiveInvolving})

	mlog.MaterializedViewLog.DependentMViewIDs = []int64{oldMView.ID}
	// A shared child can have another source. The cutover claim includes the
	// child once and every upstream source/log that the worker can rewrite.
	old, _ := is.TableByID(context.Background(), oldMView.ID)
	parent := old.Meta().Clone()
	parent.MaterializedView.BaseTableIDs = []int64{base.ID, 107}
	parent.MaterializedViewBase = &model.MaterializedViewBaseInfo{MLogID: 105, MViewIDs: []int64{106}}
	sourceBase, _ := is.TableByID(context.Background(), base.ID)
	baseInfo := sourceBase.Meta().Clone()
	baseInfo.MaterializedViewBase = &model.MaterializedViewBaseInfo{MLogID: 104, MViewIDs: []int64{oldMView.ID}}
	shadowTable, _ := is.TableByID(context.Background(), shadow.ID)
	nested := infoschema.MockInfoSchema([]*model.TableInfo{
		parent, baseInfo, shadowTable.Meta(),
		{ID: 104, Name: ast.NewCIStr("input_log"), State: model.StatePublic, MaterializedViewLog: &model.MaterializedViewLogInfo{BaseTableID: base.ID, DependentMViewIDs: []int64{oldMView.ID}}},
		{ID: 105, Name: ast.NewCIStr("output_log"), State: model.StatePublic},
		{ID: 106, Name: ast.NewCIStr("shared_child"), State: model.StatePublic, MaterializedView: &model.MaterializedViewInfo{BaseTableIDs: []int64{oldMView.ID, base.ID}}},
		{ID: 107, Name: ast.NewCIStr("second_source"), State: model.StatePublic, MaterializedViewBase: &model.MaterializedViewBaseInfo{MLogID: 108}},
		{ID: 108, Name: ast.NewCIStr("second_log"), State: model.StatePublic, MaterializedViewLog: &model.MaterializedViewLogInfo{BaseTableID: 107, DependentMViewIDs: []int64{106}}},
	})
	involving, err = buildMViewRefreshOutOfPlaceCutoverInvolvingSchemaInfo(context.Background(), nested, ast.NewCIStr("test"), oldMView.ID, shadow.ID)
	require.NoError(t, err)
	require.Len(t, involving, 7)
	tableNames := make([]string, 0, len(involving))
	for _, info := range involving {
		require.Equal(t, "test", info.Database)
		require.Equal(t, model.ExclusiveInvolving, info.Mode)
		tableNames = append(tableNames, info.Table)
	}
	// second_log serves another MV, so cutover does not rewrite or claim it.
	require.ElementsMatch(t, []string{"mv", "base", "__mv_shadow", "input_log", "output_log", "shared_child", "second_source"}, tableNames)
}

func TestBuildDropTableInvolvingSchemaInfo(t *testing.T) {
	base1 := &model.TableInfo{ID: 1, Name: ast.NewCIStr("base1")}
	base2 := &model.TableInfo{ID: 2, Name: ast.NewCIStr("base2")}
	mv := &model.TableInfo{
		ID:   3,
		Name: ast.NewCIStr("mv"),
		MaterializedView: &model.MaterializedViewInfo{
			BaseTableIDs: []int64{base1.ID, base2.ID},
		},
	}
	mlog := &model.TableInfo{
		ID:   4,
		Name: ast.NewCIStr("$mlog$base1"),
		MaterializedViewLog: &model.MaterializedViewLogInfo{
			BaseTableID: base1.ID,
		},
	}
	base1.MaterializedViewBase = &model.MaterializedViewBaseInfo{MLogID: mlog.ID}
	mlog.MaterializedViewLog.DependentMViewIDs = []int64{mv.ID}
	is := infoschema.MockInfoSchema([]*model.TableInfo{base1, base2, mv, mlog})

	involving, err := buildDropTableInvolvingSchemaInfo(context.Background(), is, "test", mv)
	require.NoError(t, err)
	require.Equal(t, []model.InvolvingSchemaInfo{
		{Database: "test", Table: "mv"},
		{Database: "test", Table: "base1"},
		{Database: "test", Table: "$mlog$base1"},
		{Database: "test", Table: "base2"},
	}, involving)

	mlog.MaterializedViewLog.DependentMViewIDs = nil
	involving, err = buildDropTableInvolvingSchemaInfo(context.Background(), is, "test", mv)
	require.NoError(t, err)
	require.Equal(t, []model.InvolvingSchemaInfo{
		{Database: "test", Table: "mv"},
		{Database: "test", Table: "base1"},
		{Database: "test", Table: "base2"},
	}, involving)

	base1.MaterializedViewBase.MLogID = 99
	_, err = buildDropTableInvolvingSchemaInfo(context.Background(), is, "test", mv)
	require.Error(t, err)
	require.True(t, infoschema.ErrTableNotExists.Equal(err))
	base1.MaterializedViewBase.MLogID = mlog.ID

	// A missing base table must not prevent dropping an orphaned MView.
	is = infoschema.MockInfoSchema([]*model.TableInfo{base1, mv, mlog})
	involving, err = buildDropTableInvolvingSchemaInfo(context.Background(), is, "test", mv)
	require.NoError(t, err)
	require.Equal(t, []model.InvolvingSchemaInfo{
		{Database: "test", Table: "mv"},
		{Database: "test", Table: "base1"},
	}, involving)

	involving, err = buildDropTableInvolvingSchemaInfo(context.Background(), is, "test", mlog)
	require.NoError(t, err)
	require.Equal(t, []model.InvolvingSchemaInfo{
		{Database: "test", Table: "$mlog$base1"},
		{Database: "test", Table: "base1"},
	}, involving)
}

func TestUpdateMaterializedViewBaseInfoOnDropMLogDependency(t *testing.T) {
	runCase := func(t *testing.T, dependent bool, baseExists bool, mlogExists bool, wrongBaseTableID bool) {
		store, err := mockstore.NewMockStore()
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })

		err = kv.RunInNewTxn(context.Background(), store, true, func(_ context.Context, txn kv.Transaction) error {
			metaMut := meta.NewMutator(txn)
			require.NoError(t, metaMut.CreateDatabase(&model.DBInfo{ID: 1, Name: ast.NewCIStr("test")}))

			base := &model.TableInfo{
				ID:   1,
				Name: ast.NewCIStr("base"),
				MaterializedViewBase: &model.MaterializedViewBaseInfo{
					MLogID:   2,
					MViewIDs: []int64{3},
				},
			}
			mlog := &model.TableInfo{
				ID:   2,
				Name: ast.NewCIStr("$mlog$base"),
				MaterializedViewLog: &model.MaterializedViewLogInfo{
					BaseTableID: 1,
				},
			}
			if dependent {
				mlog.MaterializedViewLog.DependentMViewIDs = []int64{3}
			}
			if wrongBaseTableID {
				mlog.MaterializedViewLog.BaseTableID = 4
			}
			if baseExists {
				require.NoError(t, metaMut.CreateTableOrView(1, base))
			}
			if mlogExists {
				require.NoError(t, metaMut.CreateTableOrView(1, mlog))
			}

			droppingTable := &model.TableInfo{
				ID: 3,
				MaterializedView: &model.MaterializedViewInfo{
					BaseTableIDs: []int64{1},
				},
			}
			extraInfos, err := updateMaterializedViewBaseInfoOnDrop(
				&jobContext{metaMut: metaMut},
				&model.Job{SchemaID: 1, TableID: droppingTable.ID},
				droppingTable,
			)
			if !baseExists {
				require.NoError(t, err)
				require.Empty(t, extraInfos)
				return nil
			}
			if !dependent {
				require.NoError(t, err)
				require.Len(t, extraInfos, 1)
				return nil
			}
			if !mlogExists || wrongBaseTableID {
				require.NoError(t, err)
				require.Len(t, extraInfos, 1)
				require.Empty(t, extraInfos[0].tblInfo.MaterializedViewBase.MViewIDs)
				return nil
			}
			require.NoError(t, err)
			require.Len(t, extraInfos, 2)
			require.Empty(t, extraInfos[1].tblInfo.MaterializedViewLog.DependentMViewIDs)
			return nil
		})
		require.NoError(t, err)
	}

	t.Run("dependent mlog is updated", func(t *testing.T) {
		runCase(t, true, true, true, false)
	})
	t.Run("unrelated mlog is not updated", func(t *testing.T) {
		runCase(t, false, true, true, false)
	})
	t.Run("missing base table is skipped", func(t *testing.T) {
		runCase(t, true, false, true, false)
	})
	t.Run("missing mlog does not retry a started drop", func(t *testing.T) {
		runCase(t, true, true, false, false)
	})
	t.Run("mlog with wrong base table does not retry a started drop", func(t *testing.T) {
		runCase(t, true, true, true, true)
	})
}

func TestInitMViewSession(t *testing.T) {
	sessVars := variable.NewSessionVars(nil)
	original := map[string]string{vardef.SQLModeVar: "", vardef.TimeZone: "+00:00", vardef.DivPrecisionIncrement: "2"}
	for name, value := range original {
		require.NoError(t, sessVars.SetSystemVar(name, value))
	}
	sessVars.StmtCtx.SetTimeZone(time.UTC)
	sessVars.CurrentDB = "before"
	sessVars.RowEncoder.Enable = false
	sessVars.ResourceGroupName = "before_group"
	sessVars.StmtCtx.ResourceGroupName = "before_statement_group"
	restore, err := InitMViewSession(sessVars, &model.MaterializedViewInfo{
		DefinitionSQLMode:               mysql.ModeNoBackslashEscapes,
		DefinitionDivPrecisionIncrement: 9,
		DefinitionTimeZone:              model.TimeZoneLocation{Name: "Asia/Shanghai"},
	}, "mv_db", "mv_group")
	require.NoError(t, err)
	require.True(t, sessVars.EnableMView)
	require.Equal(t, "mv_db", sessVars.CurrentDB)
	require.False(t, sessVars.RowEncoder.Enable)
	require.Equal(t, "mv_group", sessVars.ResourceGroupName)
	require.Equal(t, "mv_group", sessVars.StmtCtx.ResourceGroupName)
	require.Equal(t, 9, sessVars.DivPrecisionIncrement)
	require.True(t, sessVars.HasStatusFlag(mysql.ServerStatusNoBackslashEscaped))
	workerVars := variable.NewSessionVars(nil)
	for name, expected := range map[string]string{vardef.SQLModeVar: "NO_BACKSLASH_ESCAPES", vardef.TimeZone: "Asia/Shanghai", vardef.DivPrecisionIncrement: "9"} {
		value, keep, err := sessVars.GetSessionStatesSystemVar(name)
		require.NoError(t, err)
		require.True(t, keep)
		require.Equal(t, expected, value, name)
		require.NoError(t, workerVars.SetSystemVar(name, value))
	}
	require.Equal(t, sessVars.SQLMode, workerVars.SQLMode)
	require.Equal(t, sessVars.Location(), workerVars.Location())
	require.Equal(t, sessVars.DivPrecisionIncrement, workerVars.DivPrecisionIncrement)
	restore()
	require.False(t, sessVars.EnableMView)
	require.Equal(t, "before", sessVars.CurrentDB)
	require.False(t, sessVars.RowEncoder.Enable)
	require.Equal(t, "before_group", sessVars.ResourceGroupName)
	require.Equal(t, "before_statement_group", sessVars.StmtCtx.ResourceGroupName)
	require.Equal(t, 2, sessVars.DivPrecisionIncrement)
	require.False(t, sessVars.HasStatusFlag(mysql.ServerStatusNoBackslashEscaped))
	require.Equal(t, time.UTC, sessVars.StmtCtx.TimeZone())
	for name, expected := range original {
		value, keep, err := sessVars.GetSessionStatesSystemVar(name)
		require.NoError(t, err)
		require.True(t, keep)
		require.Equal(t, expected, value, name)
	}

	definition := &model.MaterializedViewInfo{DefinitionTimeZone: model.TimeZoneLocation{Name: "UTC"}}
	restore, err = InitMViewSession(sessVars, definition, "mv_db", "mv_group")
	require.NoError(t, err)
	require.Equal(t, vardef.DefDivPrecisionIncrement, sessVars.DivPrecisionIncrement)
	value, keep, err := sessVars.GetSessionStatesSystemVar(vardef.DivPrecisionIncrement)
	require.NoError(t, err)
	require.True(t, keep)
	require.Equal(t, "0", value)
	require.NoError(t, workerVars.SetSystemVar(vardef.DivPrecisionIncrement, value))
	require.Equal(t, sessVars.DivPrecisionIncrement, workerVars.DivPrecisionIncrement)
	restore()
	require.Equal(t, 2, sessVars.DivPrecisionIncrement)

	definition.DefinitionDivPrecisionIncrement = int(variable.GetSysVar(vardef.DivPrecisionIncrement).MaxValue) + 1
	restore, err = InitMViewSession(sessVars, definition, "mv_db", "mv_group")
	require.ErrorContains(t, err, "invalid maintenance numeric metadata")
	require.Nil(t, restore)
	require.Equal(t, 2, sessVars.DivPrecisionIncrement)
}

func TestFormatSQLMode(t *testing.T) {
	for _, s := range []string{"", mysql.DefaultSQLMode, "ANSI", "TRADITIONAL", "PAD_CHAR_TO_FULL_LENGTH,NO_BACKSLASH_ESCAPES"} {
		mode, err := mysql.GetSQLMode(mysql.FormatSQLModeStr(s))
		require.NoError(t, err)
		got, err := mysql.GetSQLMode(formatSQLMode(mode))
		require.NoError(t, err)
		require.Equal(t, mode, got, s)
	}
}
