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
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/metabuild"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	field_types "github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	storeerr "github.com/pingcap/tidb/pkg/store/driver/error"
	"github.com/pingcap/tidb/pkg/types"
	driver "github.com/pingcap/tidb/pkg/types/parser_driver"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	exeerrors "github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	plannererrors "github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/mviewutil"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/timeutil"
	"go.uber.org/zap"
)

const (
	maxMaterializedViewNestingDepth                       = 16
	mviewAttrAlertWarning                                 = "mview_alert_warning"
	mviewAttrAlertOverdue                                 = "mview_alert_overdue"
	mviewAttrAlertRefreshFailed                           = "mview_alert_refresh_failed"
	alterMaterializedScheduleInfoUpdateLockWaitTimeoutSec = int64(10)
	mviewCutoverPurgeLockWaitTimeoutSec                   = int64(5)
	mviewCutoverPurgeLockTimeout                          = time.Minute
	mviewShadowTableRetention                             = 7 * 24 * time.Hour
)

// InferMaterializedViewSchema derives SELECT output types against a private
// candidate base-table definition. The session layer wires the planner implementation
// without a dependency from DDL to planner/core. The caller applies the MV's definition settings.
var InferMaterializedViewSchema func(context.Context, sessionctx.Context, infoschema.InfoSchema, *ast.SelectStmt, *model.TableInfo) ([]*types.FieldType, error)

// This job-only authorization stays in a map preserved by pre-fix owner codecs.
const mviewBuildReadOnlySchemaKey = "__tidb_mview_build_read_only_schema"

func (w *worker) acquireMLogPurgeAdvisoryLockForCutover(jobCtx *jobContext, job *model.Job, mlogID int64) (err error) {
	timeout := mviewCutoverPurgeLockTimeout
	failpoint.Inject("mockMViewOutOfPlacePurgeAdvisoryLockTimeout", func(val failpoint.Value) {
		timeoutMillis := val.(int)
		timeout = time.Duration(timeoutMillis) * time.Millisecond
	})
	ctx, cancel := context.WithTimeoutCause(
		kv.WithInternalSourceType(jobCtx.stepCtx, kv.InternalTxnDDL),
		timeout,
		exeerrors.ErrMVAdvisoryLockConflict.FastGenByArgs(fmt.Sprintf(
			"refresh materialized view complete OUT OF PLACE cutover for %s.%s: timed out waiting for materialized view log purge; retry refresh",
			job.SchemaName, job.TableName)),
	)
	defer func() {
		// Advisory lock acquisition has its own context. Recheck the budget on
		// return, including when acquisition succeeds or SQL reports cancellation.
		if ctx.Err() != nil {
			err = errors.Trace(context.Cause(ctx))
		}
		cancel()
	}()
	requestSctx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer w.sessPool.Put(requestSctx)
	requestSess := sess.NewSession(requestSctx)
	lockName := mviewutil.PurgeAdvisoryLockName(mlogID)
	for {
		if ctx.Err() != nil {
			return errors.Trace(context.Cause(ctx))
		}
		// Cancellation must commit independently so the purge monitor can see it
		// while the optimistic cutover transaction is waiting for the lock.
		_, err := requestSess.Execute(ctx, `UPDATE mysql.tidb_mlog_purge_hist
SET CANCEL_REQUEST_TIME = NOW(6),
	CANCEL_REQUESTED_BY = 'materialized view cutover'
WHERE MLOG_ID = %?
	AND PURGE_STATUS = 'running'
	AND CANCEL_REQUEST_TIME IS NULL`, "mview-cutover-cancel-purge", mlogID)
		if err != nil {
			return errors.Trace(err)
		}
		if err := w.sess.GetAdvisoryLock(lockName, mviewCutoverPurgeLockWaitTimeoutSec); err == nil {
			// The scheduler releases job-scoped advisory locks after schema sync,
			// including on cancellation or failure. Retain this lock across retries.
			return nil
		} else if !storeerr.ErrLockWaitTimeout.Equal(err) {
			return errors.Trace(err)
		}
		// A purge can acquire its lock before publishing running history, or a
		// new purge can start between cancellation and acquisition. Cancel again.
		failpoint.InjectCall("mViewOutOfPlacePurgeAdvisoryLockRetry", mlogID)
	}
}

// FieldTypeForMaterializedViewLogColumn returns the field type used to copy a
// base table column into a materialized view log table.
func FieldTypeForMaterializedViewLogColumn(baseCol *model.ColumnInfo) types.FieldType {
	ft := *baseCol.FieldType.Clone()
	ft.DelFlag(mysql.PriKeyFlag | mysql.UniqueKeyFlag | mysql.MultipleKeyFlag | mysql.AutoIncrementFlag | mysql.OnUpdateNowFlag)
	normalizeMaterializedViewLogBlobFlen(&ft)
	return ft
}

func normalizeMaterializedViewLogBlobFlen(ft *types.FieldType) {
	if ft.GetType() == mysql.TypeBlob && ft.GetFlen() == blobMaxLength {
		ft.SetFlen(types.UnspecifiedLength)
	}
}

func checkMaterializedViewLogColumnSupportedForOp(operation string, col *model.ColumnInfo) error {
	if col.GetType() == mysql.TypeJSON {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("%s does not support JSON column %s", operation, col.Name.O)
	}
	if types.IsTypeBlob(col.GetType()) && col.GetCharset() == charset.CharsetBin {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("%s does not support BLOB column %s", operation, col.Name.O)
	}
	return nil
}

// CheckMaterializedViewLogColumnSupported checks whether a column can be copied into an MV log.
func CheckMaterializedViewLogColumnSupported(col *model.ColumnInfo) error {
	return checkMaterializedViewLogColumnSupportedForOp("CREATE MATERIALIZED VIEW LOG", col)
}

// BuildMaterializedViewLogTableInfo builds the table and metadata for a materialized view log.
func BuildMaterializedViewLogTableInfo(
	ctx sessionctx.Context,
	schemaName ast.CIStr,
	schemaCharset string,
	schemaCollate string,
	placementPolicyRef *model.PolicyRefInfo,
	baseTableInfo *model.TableInfo,
	stmt *ast.CreateMaterializedViewLogStmt,
	metaBuildOptions ...metabuild.Option,
) (*model.TableInfo, error) {
	mlogName := model.MaterializedViewLogTableName(baseTableInfo.Name)
	if err := checkTooLongTable(mlogName); err != nil {
		return nil, err
	}

	colMap := make(map[string]*model.ColumnInfo, len(baseTableInfo.Columns))
	for _, col := range baseTableInfo.Columns {
		colMap[col.Name.L] = col
	}
	seenCols := make(map[string]struct{}, len(stmt.Cols))
	colDefs := make([]*ast.ColumnDef, 0, len(stmt.Cols)+2)
	for _, c := range stmt.Cols {
		if _, exists := seenCols[c.L]; exists {
			return nil, infoschema.ErrColumnExists.GenWithStackByArgs(c.O)
		}
		seenCols[c.L] = struct{}{}
		if c.L == strings.ToLower(model.MaterializedViewLogDMLTypeColumnName) || c.L == strings.ToLower(model.MaterializedViewLogOldNewColumnName) {
			return nil, infoschema.ErrColumnExists.GenWithStackByArgs(c.O)
		}
		baseCol := colMap[c.L]
		if baseCol == nil {
			return nil, infoschema.ErrColumnNotExists.GenWithStackByArgs(c.O, stmt.Table.Name.O)
		}
		if err := CheckMaterializedViewLogColumnSupported(baseCol); err != nil {
			return nil, err
		}
		ft := FieldTypeForMaterializedViewLogColumn(baseCol)
		colDefs = append(colDefs, &ast.ColumnDef{Name: &ast.ColumnName{Name: c}, Tp: &ft})
	}

	metaCols := []struct {
		name string
		tp   byte
		flen int
	}{
		{name: model.MaterializedViewLogDMLTypeColumnName, tp: mysql.TypeVarchar, flen: 1},
		{name: model.MaterializedViewLogOldNewColumnName, tp: mysql.TypeTiny, flen: 4},
	}
	for _, metaCol := range metaCols {
		ft := field_types.NewFieldType(metaCol.tp)
		ft.SetFlen(metaCol.flen)
		ft.SetFlag(mysql.NotNullFlag)
		colDefs = append(colDefs, &ast.ColumnDef{Name: &ast.ColumnName{Name: ast.NewCIStr(metaCol.name)}, Tp: ft})
	}

	createTableStmt := &ast.CreateTableStmt{
		Table:   &ast.TableName{Schema: schemaName, Name: mlogName},
		Cols:    colDefs,
		Options: stmt.Options,
	}
	mlogTableInfo, err := BuildTableInfoWithStmt(
		NewMetaBuildContextWithSctx(ctx, metaBuildOptions...),
		createTableStmt,
		schemaCharset,
		schemaCollate,
		placementPolicyRef,
	)
	if err != nil {
		return nil, err
	}

	var purgeMethod, purgeStartWith, purgeNext string
	logAccumulationAlertRows, err := BuildMLogAccumulationAlertRows(stmt.AccumulationAlert)
	if err != nil {
		return nil, err
	}
	if stmt.Purge != nil {
		if stmt.Purge.Immediate {
			return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("PURGE IMMEDIATE is not supported for CREATE MATERIALIZED VIEW LOG")
		}
		purgeMethod = "DEFERRED"
		if stmt.Purge.StartWith != nil {
			purgeStartWith, err = BuildAndValidateMViewScheduleExpr(ctx, stmt.Purge.StartWith, "PURGE START WITH")
			if err != nil {
				return nil, err
			}
		}
		if stmt.Purge.Next == nil {
			return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("PURGE NEXT is required for CREATE MATERIALIZED VIEW LOG")
		}
		purgeNext, err = BuildAndValidateMViewScheduleExpr(ctx, stmt.Purge.Next, "PURGE NEXT")
		if err != nil {
			return nil, err
		}
	}
	mlogTableInfo.MaterializedViewLog = &model.MaterializedViewLogInfo{
		BaseTableID:              baseTableInfo.ID,
		Columns:                  stmt.Cols,
		PurgeMethod:              purgeMethod,
		PurgeStartWith:           purgeStartWith,
		PurgeNext:                purgeNext,
		LogAccumulationAlertRows: logAccumulationAlertRows,
		PurgeScheduleSQLMode:     ctx.GetSessionVars().SQLMode,
	}
	return mlogTableInfo, nil
}

func errUnsupportedMaterializedViewOnPartitionTable(op string) error {
	return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(op + " on partition table")
}

func isValidMaterializedViewLogBaseTable(schemaLowerName string, tblInfo *model.TableInfo) bool {
	if tblInfo == nil ||
		metadef.IsMemOrSysDB(schemaLowerName) ||
		tblInfo.IsView() ||
		tblInfo.IsSequence() ||
		tblInfo.TempTableType != model.TempTableNone ||
		tblInfo.MaterializedViewShadow != nil ||
		tblInfo.MaterializedViewLog != nil {
		return false
	}
	if tblInfo.MaterializedView != nil {
		return tblInfo.State == model.StatePublic && tblInfo.MaterializedView.GetInitBuildState().IsReady()
	}
	return true
}

// formatSQLMode formats mode as the value of the sql_mode variable.
func formatSQLMode(mode mysql.SQLMode) string {
	names := make([]string, 0, len(mysql.Str2SQLMode))
	for name, m := range mysql.Str2SQLMode {
		if mode&m != 0 {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return strings.Join(names, ",")
}

// InitMViewSession applies the MV definition and maintenance state and returns its restore function.
func InitMViewSession(
	sessVars *variable.SessionVars,
	mviewInfo *model.MaterializedViewInfo,
	currentDB, resourceGroup string,
) (func(), error) {
	if mviewInfo == nil {
		return nil, errors.New("materialized view: missing definition metadata")
	}
	if mviewInfo.DefinitionDivPrecisionIncrement < 0 || mviewInfo.DefinitionDivPrecisionIncrement > int(variable.GetSysVar(vardef.DivPrecisionIncrement).MaxValue) {
		return nil, errors.New("materialized view: invalid maintenance numeric metadata")
	}
	timezone := mviewInfo.DefinitionTimeZone.Clone()
	loc, err := timezone.GetLocation()
	if err != nil {
		return nil, errors.Annotate(err, "materialized view: invalid definition timezone")
	}

	originalDB := sessVars.CurrentDB
	originalResourceGroup := sessVars.ResourceGroupName
	originalStmtResourceGroup := sessVars.StmtCtx.ResourceGroupName
	origEnableMView := sessVars.EnableMView
	if err := sessVars.SetSystemVar(vardef.TiDBMViewEnable, "on"); err != nil {
		return nil, errors.Annotate(err, "materialized view: failed to enable materialized view support")
	}
	origSQLMode := sessVars.SQLMode
	origDivPrecisionIncrement := sessVars.DivPrecisionIncrement
	origTimeZone := sessVars.TimeZone
	origMViewMaintenance := sessVars.InMViewMaintenance
	origStmtCtxTimeZone := sessVars.StmtCtx.TimeZone()
	origTypeFlags := sessVars.StmtCtx.TypeFlags()
	origErrLevels := sessVars.StmtCtx.ErrLevels()

	originalVars := make(map[string]string, 3)
	restore := func() {
		sessVars.CurrentDB = originalDB
		sessVars.ResourceGroupName = originalResourceGroup
		sessVars.StmtCtx.ResourceGroupName = originalStmtResourceGroup
		if err := sessVars.SetSystemVar(vardef.TiDBMViewEnable, variable.BoolToOnOff(origEnableMView)); err != nil {
			logutil.DDLLogger().Warn("materialized view: failed to restore materialized view enablement", zap.Error(err))
		}
		for name, value := range originalVars {
			if err := sessVars.SetSystemVar(name, value); err != nil {
				logutil.DDLLogger().Warn("materialized view: failed to restore session variable", zap.String("name", name), zap.Error(err))
			}
		}
		sessVars.SQLMode = origSQLMode
		sessVars.DivPrecisionIncrement = origDivPrecisionIncrement
		sessVars.InMViewMaintenance = origMViewMaintenance
		sessVars.SetStatusFlag(mysql.ServerStatusNoBackslashEscaped, origSQLMode.HasNoBackslashEscapesMode())
		sessVars.TimeZone = origTimeZone
		sessVars.StmtCtx.SetTimeZone(origStmtCtxTimeZone)
		sessVars.StmtCtx.SetTypeFlags(origTypeFlags)
		sessVars.StmtCtx.SetErrLevels(origErrLevels)
	}
	for _, assignment := range []struct{ name, value string }{
		{vardef.SQLModeVar, formatSQLMode(mviewInfo.DefinitionSQLMode)},
		{vardef.TimeZone, timeutil.ZoneName(loc)},
		{vardef.DivPrecisionIncrement, strconv.Itoa(mviewInfo.DefinitionDivPrecisionIncrement)},
	} {
		oldValue, err := sessVars.SetSystemVarWithOldStateAsRet(assignment.name, assignment.value)
		if err != nil {
			restore()
			return nil, errors.Annotatef(err, "materialized view: failed to set %s", assignment.name)
		}
		originalVars[assignment.name] = oldValue
	}
	sessVars.CurrentDB = currentDB
	if resourceGroup != "" {
		sessVars.ResourceGroupName = resourceGroup
	}
	sessVars.StmtCtx.ResourceGroupName = sessVars.ResourceGroupName
	sessVars.InMViewMaintenance = true
	sessVars.StmtCtx.SetTimeZone(loc)
	sessVars.StmtCtx.SetTypeFlags(expression.MaterializedScheduleTypeFlagsWithSQLMode(sessVars.SQLMode))
	sessVars.StmtCtx.SetErrLevels(expression.MaterializedScheduleErrLevelsWithSQLMode(sessVars.SQLMode))
	return restore, nil
}

// ApplyMViewExecutionSessionVars applies MV execution vars onto a session and returns a restore closure.
func ApplyMViewExecutionSessionVars(sessVars *variable.SessionVars, target variable.MViewExecutionSessionVars) (func(), error) {
	return applyMViewExecutionSessionVars(sessVars, target, false)
}

// ApplyMViewExecutionSessionVarsBestEffort applies maintenance variables while retaining the
// current value for settings unavailable on an older server.
func ApplyMViewExecutionSessionVarsBestEffort(sessVars *variable.SessionVars, target variable.MViewExecutionSessionVars) (func(), error) {
	return applyMViewExecutionSessionVars(sessVars, target, true)
}

func applyMViewExecutionSessionVars(
	sessVars *variable.SessionVars,
	target variable.MViewExecutionSessionVars,
	bestEffort bool,
) (func(), error) {
	return variable.ApplyMViewExecutionSessionVarsWithConfig(
		sessVars,
		target,
		variable.MViewExecutionSessionVarsApplyConfig{
			MaintainMemQuotaVarName:             vardef.TiDBMemQuotaQuery,
			MaintainIsolationReadEnginesVarName: vardef.TiDBIsolationReadEngines,
			CaptureAppliedVars:                  variable.CaptureAppliedMViewExecutionSessionVars,
			BestEffort:                          bestEffort,
			InjectApplyError:                    maybeMockMViewExecutionSessionVarApplyError,
			OnApplyError: func(name, value string, err error) {
				logutil.DDLLogger().Warn(
					"mv execution: failed to apply session var, fallback to current session value",
					zap.String("var", name),
					zap.String("value", value),
					zap.Error(err),
				)
			},
			OnRestoreError: func(name, originValue, currentValue string, err error) {
				logutil.DDLLogger().Warn(
					"mv execution: failed to restore session var",
					zap.String("var", name),
					zap.String("origin", originValue),
					zap.String("current", currentValue),
					zap.Error(err),
				)
			},
		},
	)
}

func maybeMockMViewExecutionSessionVarApplyError(varName string) error {
	var err error
	failpoint.Inject("mockMViewExecutionSessionVarApplyError", func(val failpoint.Value) {
		targetVar, ok := val.(string)
		if ok && targetVar == varName {
			err = errors.Errorf("mock mv execution session var apply error: %s", varName)
		}
	})
	return err
}

// AddMViewExecutionSessionVarsToJob snapshots MV execution vars into the DDL job.
func AddMViewExecutionSessionVarsToJob(job *model.Job, sessVars *variable.SessionVars) {
	if job == nil || sessVars == nil {
		return
	}
	if job.SessionVars == nil {
		job.SessionVars = make(map[string]string)
	}
	target := variable.CaptureMViewExecutionSessionVars(sessVars)
	job.AddSystemVars(vardef.TiDBMViewMaintainMemQuota, strconv.FormatInt(target.MaintainMemQuota, 10))
	job.AddSystemVars(vardef.TiDBMViewMaintainIsolationReadEngines, target.IsolationReadEngines)
	job.AddSystemVars(vardef.TiDBMaxTiFlashThreads, strconv.FormatInt(target.TiFlashMaxThreads, 10))
	job.AddSystemVars(vardef.TiDBMaxBytesBeforeTiFlashExternalJoin, strconv.FormatInt(target.TiFlashMaxBytesBeforeExtJoin, 10))
	job.AddSystemVars(vardef.TiDBMaxBytesBeforeTiFlashExternalGroupBy, strconv.FormatInt(target.TiFlashMaxBytesBeforeExtAgg, 10))
	job.AddSystemVars(vardef.TiDBMaxBytesBeforeTiFlashExternalSort, strconv.FormatInt(target.TiFlashMaxBytesBeforeExtSort, 10))
	job.AddSystemVars(vardef.TiFlashMemQuotaQueryPerNode, strconv.FormatInt(target.TiFlashMemQuotaQueryPerNode, 10))
	job.AddSystemVars(vardef.TiFlashQuerySpillRatio, strconv.FormatFloat(target.TiFlashQuerySpillRatio, 'f', -1, 64))
	job.AddSystemVars(vardef.TiFlashFineGrainedShuffleStreamCount, strconv.FormatInt(target.FineGrainedStreamCount, 10))
	job.AddSystemVars(vardef.TiFlashFineGrainedShuffleBatchSize, strconv.FormatUint(target.FineGrainedBatchSize, 10))
	job.AddSystemVars(vardef.TiDBMViewMaintainImportThreads, strconv.Itoa(target.ImportThreads))
	job.AddSystemVars(vardef.TiDBMViewMaintainImportDiskQuota, target.ImportDiskQuota)
	job.AddSystemVars(vardef.TiDBTrackAggregateMemoryUsage, variable.BoolToOnOff(target.TrackAggregateMemoryUsage))
	job.AddSystemVars(vardef.TiDBEnableParallelHashaggSpill, variable.BoolToOnOff(target.EnableParallelHashaggSpill))
}

// MViewExecutionSessionVarsFromJob reconstructs MV execution vars from a DDL job.
func MViewExecutionSessionVarsFromJob(job *model.Job, defaultSessVars *variable.SessionVars) (variable.MViewExecutionSessionVars, error) {
	target := variable.CaptureAppliedMViewExecutionSessionVars(defaultSessVars)
	if job == nil {
		return target, nil
	}

	if val, ok := job.GetSystemVars(vardef.TiDBMViewMaintainMemQuota); ok {
		target.MaintainMemQuota = variable.TidbOptInt64(val, target.MaintainMemQuota)
	}
	if val, ok := job.GetSystemVars(vardef.TiDBMViewMaintainIsolationReadEngines); ok {
		target.IsolationReadEngines = val
	}
	if val, ok := job.GetSystemVars(vardef.TiDBMaxTiFlashThreads); ok {
		target.TiFlashMaxThreads = variable.TidbOptInt64(val, target.TiFlashMaxThreads)
	}
	if val, ok := job.GetSystemVars(vardef.TiDBMaxBytesBeforeTiFlashExternalJoin); ok {
		target.TiFlashMaxBytesBeforeExtJoin = variable.TidbOptInt64(val, target.TiFlashMaxBytesBeforeExtJoin)
	}
	if val, ok := job.GetSystemVars(vardef.TiDBMaxBytesBeforeTiFlashExternalGroupBy); ok {
		target.TiFlashMaxBytesBeforeExtAgg = variable.TidbOptInt64(val, target.TiFlashMaxBytesBeforeExtAgg)
	}
	if val, ok := job.GetSystemVars(vardef.TiDBMaxBytesBeforeTiFlashExternalSort); ok {
		target.TiFlashMaxBytesBeforeExtSort = variable.TidbOptInt64(val, target.TiFlashMaxBytesBeforeExtSort)
	}
	if val, ok := job.GetSystemVars(vardef.TiFlashMemQuotaQueryPerNode); ok {
		target.TiFlashMemQuotaQueryPerNode = variable.TidbOptInt64(val, target.TiFlashMemQuotaQueryPerNode)
	}
	if val, ok := job.GetSystemVars(vardef.TiFlashQuerySpillRatio); ok {
		ratio, err := strconv.ParseFloat(val, 64)
		if err != nil {
			return variable.MViewExecutionSessionVars{}, errors.Annotatef(err, "invalid %s", vardef.TiFlashQuerySpillRatio)
		}
		target.TiFlashQuerySpillRatio = ratio
	}
	if val, ok := job.GetSystemVars(vardef.TiFlashFineGrainedShuffleStreamCount); ok {
		target.FineGrainedStreamCount = variable.TidbOptInt64(val, target.FineGrainedStreamCount)
	}
	if val, ok := job.GetSystemVars(vardef.TiFlashFineGrainedShuffleBatchSize); ok {
		target.FineGrainedBatchSize = uint64(variable.TidbOptInt64(val, int64(target.FineGrainedBatchSize)))
	}
	if val, ok := job.GetSystemVars(vardef.TiDBMViewMaintainImportThreads); ok {
		target.ImportThreads = variable.TidbOptInt(val, target.ImportThreads)
	}
	if val, ok := job.GetSystemVars(vardef.TiDBMViewMaintainImportDiskQuota); ok {
		target.ImportDiskQuota = val
	}
	if val, ok := job.GetSystemVars(vardef.TiDBTrackAggregateMemoryUsage); ok {
		target.TrackAggregateMemoryUsage = variable.TiDBOptOn(val)
	}
	if val, ok := job.GetSystemVars(vardef.TiDBEnableParallelHashaggSpill); ok {
		target.EnableParallelHashaggSpill = variable.TiDBOptOn(val)
	}
	return target, nil
}

// BuildMViewImportIntoOptions builds the WITH options shared by MV IMPORT INTO execution.
func BuildMViewImportIntoOptions(importThreads int, importDiskQuota string) []string {
	options := []string{"disable_precheck"}
	if importThreads > 0 {
		options = append(options, fmt.Sprintf("thread=%d", importThreads))
	}
	if importDiskQuota != "" {
		options = append(options, sqlescape.MustEscapeSQL("disk_quota=%?", importDiskQuota))
	}
	return options
}

func checkMaterializedViewEnabled(ctx sessionctx.Context) error {
	sessionVars := ctx.GetSessionVars() //nolint:forbidigo
	if !sessionVars.EnableMView {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack(
			"Materialized View is disabled, please set `tidb_mview_enable` to `ON` to enable it",
		)
	}
	if !vardef.IsMDLEnabled() {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack(
			"Materialized views and materialized view logs require tidb_enable_metadata_lock to be ON",
		)
	}
	return nil
}

func (e *executor) CreateMaterializedViewLog(ctx sessionctx.Context, s *ast.CreateMaterializedViewLogStmt) error {
	if err := checkMaterializedViewEnabled(ctx); err != nil {
		return err
	}
	sessionVars := ctx.GetSessionVars() //nolint:forbidigo
	is := e.infoCache.GetLatest()
	schemaName := s.Table.Schema
	if schemaName.O == "" {
		if sessionVars.CurrentDB == "" {
			return errors.Trace(plannererrors.ErrNoDB)
		}
		schemaName = ast.NewCIStr(sessionVars.CurrentDB)
		s.Table.Schema = schemaName
	}
	schema, ok := is.SchemaByName(schemaName)
	if !ok {
		return infoschema.ErrDatabaseNotExists.GenWithStackByArgs(schemaName)
	}

	baseTable, err := is.TableByName(e.ctx, schemaName, s.Table.Name)
	if err != nil {
		return err
	}
	baseTableInfo := baseTable.Meta()
	if !isValidMaterializedViewLogBaseTable(schemaName.L, baseTableInfo) {
		return dbterror.ErrWrongObject.GenWithStackByArgs(schemaName, s.Table.Name, "BASE TABLE")
	}
	if baseTableInfo.GetPartitionInfo() != nil {
		return errUnsupportedMaterializedViewOnPartitionTable("CREATE MATERIALIZED VIEW LOG")
	}

	mlogName := model.MaterializedViewLogTableName(baseTableInfo.Name)
	if _, err = is.TableByName(e.ctx, schemaName, mlogName); err == nil {
		err = infoschema.ErrTableExists.FastGenByArgs(ast.Ident{Schema: schemaName, Name: mlogName})
		if s.IfNotExists {
			sessionVars.StmtCtx.AppendNote(err)
			return nil
		}
		return err
	} else if !infoschema.ErrTableNotExists.Equal(err) {
		return err
	}

	mlogTableInfo, err := BuildMaterializedViewLogTableInfo(
		ctx,
		schemaName,
		schema.Charset,
		schema.Collate,
		schema.PlacementPolicyRef,
		baseTableInfo,
		s,
	)
	if err != nil {
		return err
	}

	if err := validateFK(is, nil, fkOpAdd{schema: schema.Name.L, tbl: mlogTableInfo}); err != nil {
		return err
	}
	job := &model.Job{
		Version:    model.GetJobVerInUse(),
		SchemaID:   schema.ID,
		SchemaName: schema.Name.L,
		TableName:  mlogTableInfo.Name.L,
		Type:       model.ActionCreateMaterializedViewLog,
		BinlogInfo: &model.HistoryInfo{},
		InvolvingSchemaInfo: []model.InvolvingSchemaInfo{
			{Database: schema.Name.L, Table: mlogTableInfo.Name.L},
			{Database: schema.Name.L, Table: baseTableInfo.Name.L},
		},
		CDCWriteSource: ctx.GetSessionVars().CDCWriteSource,
		SQLMode:        ctx.GetSessionVars().SQLMode,
		SessionVars:    make(map[string]string),
	}
	job.AddSystemVars(vardef.TiDBScatterRegion, getScatterScopeFromSessionctx(ctx))
	jobW := NewJobWrapperWithArgs(job, &model.CreateMaterializedViewLogArgs{TableInfo: mlogTableInfo}, false)
	if err := e.DoDDLJobWrapper(ctx, jobW); err != nil {
		// A concurrent creator may have won after the existence precheck.
		if s.IfNotExists && infoschema.ErrTableExists.Equal(err) {
			sessionVars.StmtCtx.AppendNote(err)
			return nil
		}
		return errors.Trace(err)
	}
	var scatterScope string
	if val, ok := jobW.GetSystemVars(vardef.TiDBScatterRegion); ok {
		scatterScope = val
	}
	return errors.Trace(e.createTableWithInfoPost(ctx, mlogTableInfo, jobW.SchemaID, scatterScope))
}

const (
	mviewColumnKeyFlags    = mysql.PriKeyFlag | mysql.UniqueKeyFlag | mysql.MultipleKeyFlag
	mviewSourceColumnFlags = mviewColumnKeyFlags | mysql.AutoIncrementFlag | mysql.OnUpdateNowFlag |
		mysql.PreventNullInsertFlag | mysql.GeneratedColumnFlag
)

// MV outputs have their own constraints and defaults, independent of the source columns.
func materializedViewOutputColumnDef(name ast.CIStr, resultType *types.FieldType) *ast.ColumnDef {
	ft := resultType.Clone()
	ft.DelFlag(mviewSourceColumnFlags | mysql.NoDefaultValueFlag)
	return &ast.ColumnDef{Name: &ast.ColumnName{Name: name}, Tp: ft}
}

func (e *executor) CreateMaterializedView(ctx sessionctx.Context, s *ast.CreateMaterializedViewStmt) error {
	if err := checkMaterializedViewEnabled(ctx); err != nil {
		return err
	}
	sessionVars := ctx.GetSessionVars() //nolint:forbidigo
	is := e.infoCache.GetLatest()
	schemaName := s.ViewName.Schema
	if schemaName.O == "" {
		if sessionVars.CurrentDB == "" {
			return errors.Trace(plannererrors.ErrNoDB)
		}
		schemaName = ast.NewCIStr(sessionVars.CurrentDB)
		s.ViewName.Schema = schemaName
	}
	schema, ok := is.SchemaByName(schemaName)
	if !ok {
		return infoschema.ErrDatabaseNotExists.GenWithStackByArgs(schemaName)
	}
	if s.IfNotExists && is.TableExists(schemaName, s.ViewName.Name) {
		sessionVars.StmtCtx.AppendNote(infoschema.ErrTableExists.FastGenByArgs(ast.Ident{Schema: schemaName, Name: s.ViewName.Name}))
		return nil
	}
	if _, err := validateCommentLength(sessionVars.StmtCtx.ErrCtx(), sessionVars.SQLMode, s.ViewName.Name.L, &s.Comment, dbterror.ErrTooLongTableComment); err != nil {
		return errors.Trace(err)
	}

	// Stage-1 only supports a single-table SELECT as MV definition input.
	sel, ok := s.Select.(*ast.SelectStmt)
	if !ok {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW only supports SELECT statement")
	}
	baseTableName, err := extractSingleTableNameFromSelect(sel)
	if err != nil {
		return err
	}
	if baseTableName.Schema.L == "" {
		baseTableName.Schema = schemaName
	}
	if baseTableName.Schema.L != schemaName.L {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW only supports base table in the same schema")
	}

	baseTable, err := is.TableByName(e.ctx, baseTableName.Schema, baseTableName.Name)
	if err != nil {
		return err
	}
	baseTableInfo := baseTable.Meta()
	if err := validateMaterializedViewSourceState(schemaName.O, baseTableInfo); err != nil {
		return err
	}
	if err := validateMaterializedViewNestingDepth(baseTableInfo, func(tableID int64) (*model.TableInfo, error) {
		tbl, ok := is.TableByID(e.ctx, tableID)
		if !ok {
			return nil, infoschema.ErrTableNotExists.GenWithStackByArgs(schemaName.O, fmt.Sprintf("(Table ID %d)", tableID))
		}
		return tbl.Meta(), nil
	}); err != nil {
		return err
	}
	baseTableID := baseTableInfo.ID

	if baseTableInfo.MaterializedViewBase == nil || baseTableInfo.MaterializedViewBase.MLogID == 0 {
		return errors.Errorf("materialized view log does not exist for source object %s.%s", baseTableName.Schema.O, baseTableName.Name.O)
	}
	mlogTable, ok := is.TableByID(e.ctx, baseTableInfo.MaterializedViewBase.MLogID)
	if !ok {
		return errors.Errorf("materialized view log id %d does not exist for source object %s.%s", baseTableInfo.MaterializedViewBase.MLogID, baseTableName.Schema.O, baseTableName.Name.O)
	}
	mlogTableInfo := mlogTable.Meta()
	if err := validateMaterializedViewSourceMLog(schemaName.O, baseTableInfo, mlogTableInfo); err != nil {
		return err
	}

	if sel.Where != nil {
		// Current-time functions can be folded within one statement, but their
		// results can change between refreshes without producing any MLog rows.
		currentTimeChecker := &mviewCurrentTimeChecker{}
		ast.Walk(sel.Where, currentTimeChecker)
		if currentTimeChecker.hasCurrentTime {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW WHERE clause must be deterministic")
		}
	}

	// Validate Stage-1 query contract and ensure MV LOG columns cover query references.
	queryAnalysis, err := validateCreateMaterializedViewQuery(
		ctx,
		baseTableName,
		baseTableInfo,
		mlogTableInfo.MaterializedViewLog.Columns,
		s.Select,
	)
	if err != nil {
		return err
	}
	// FAST refresh uses the stored SUM as its starting point. Clipping it on overflow
	// would lose information needed by subsequent refreshes.
	if queryAnalysis.HasSum && !sessionVars.SQLMode.HasStrictMode() {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW with SUM requires strict SQL mode (STRICT_TRANS_TABLES or STRICT_ALL_TABLES)")
	}
	groupByInfos := queryAnalysis.GroupByInfos
	normalizeMVDefinitionHintDBNames(s.Select, schemaName)

	selectSQL, err := restoreNodeToCanonicalSQL(s.Select)
	if err != nil {
		return err
	}

	// Derive MV physical column types from the query output schema.
	exec := ctx.GetRestrictedSQLExecutor()
	kctx := kv.WithInternalSourceType(e.ctx, kv.InternalTxnDDL)
	definitionSQLMode := sessionVars.SQLMode
	definitionDivPrecisionIncrement := sessionVars.DivPrecisionIncrement
	definitionTimeZone := sessionVars.TimeZone
	setupDefinitionSession := sqlexec.ExecOptionWithSessionVarsSetup(func(vars *variable.SessionVars) func() {
		originalSQLMode := vars.SQLMode
		originalDivPrecisionIncrement := vars.DivPrecisionIncrement
		originalTimeZone := vars.TimeZone
		originalTypeFlags := vars.StmtCtx.TypeFlags()
		originalErrLevels := vars.StmtCtx.ErrLevels()
		originalStmtTimeZone := vars.StmtCtx.TimeZone()

		vars.SQLMode = definitionSQLMode
		vars.DivPrecisionIncrement = definitionDivPrecisionIncrement
		vars.TimeZone = definitionTimeZone
		vars.StmtCtx.SetTypeFlags(reorgTypeFlagsWithSQLMode(definitionSQLMode))
		vars.StmtCtx.SetErrLevels(reorgErrLevelsWithSQLMode(definitionSQLMode))
		vars.StmtCtx.SetTimeZone(definitionTimeZone)

		return func() {
			vars.SQLMode = originalSQLMode
			vars.DivPrecisionIncrement = originalDivPrecisionIncrement
			vars.TimeZone = originalTimeZone
			vars.StmtCtx.SetTypeFlags(originalTypeFlags)
			vars.StmtCtx.SetErrLevels(originalErrLevels)
			if originalStmtTimeZone != nil {
				vars.StmtCtx.SetTimeZone(originalStmtTimeZone)
			} else {
				vars.StmtCtx.SetTimeZone(vars.Location())
			}
		}
	})
	/* #nosec G202: selectSQL is restored from AST (single statement, no user-provided placeholders). */
	_, resultFields, err := exec.ExecRestrictedSQL(
		kctx,
		[]sqlexec.OptionFuncAlias{setupDefinitionSession},
		"SELECT * FROM ("+selectSQL+") AS `tidb_mv_query` LIMIT 0",
	)
	if err != nil {
		return err
	}
	if len(resultFields) != len(s.Cols) {
		return errors.Errorf("materialized view column count %d does not match query output %d", len(s.Cols), len(resultFields))
	}

	colDefs := make([]*ast.ColumnDef, 0, len(resultFields))
	for i, rf := range resultFields {
		colDefs = append(colDefs, materializedViewOutputColumnDef(s.Cols[i], &rf.Column.FieldType))
	}

	// Build group-key index for one-row-per-group semantics (PK when all keys are NOT NULL, else UNIQUE).
	keys := make([]*ast.IndexPartSpecification, 0, len(groupByInfos))
	allGroupByNotNull := true
	for _, info := range groupByInfos {
		keys = append(keys, &ast.IndexPartSpecification{
			Column: &ast.ColumnName{Name: s.Cols[info.SelectIdx]},
			Length: types.UnspecifiedLength,
		})
		if !info.NotNull {
			allGroupByNotNull = false
		}
	}

	constraintType := ast.ConstraintUniq
	if allGroupByNotNull {
		constraintType = ast.ConstraintPrimaryKey
	}
	constraints := []*ast.Constraint{{Tp: constraintType, Keys: keys}}

	createTableStmt := &ast.CreateTableStmt{
		Table:       s.ViewName,
		Cols:        colDefs,
		Constraints: constraints,
		Options:     s.Options,
	}
	mvTableInfo, err := BuildTableInfoWithStmt(
		NewMetaBuildContextWithSctx(ctx),
		createTableStmt,
		schema.Charset,
		schema.Collate,
		schema.PlacementPolicyRef,
	)
	if err != nil {
		return err
	}
	mvTableInfo.Comment = s.Comment

	refreshMethod, refreshStartWith, refreshNext, err := buildMViewRefreshMeta(ctx, s.Refresh)
	if err != nil {
		return err
	}
	alertWarningSec, alertOverdueSec, alertRefreshFailed, err := parseMViewAttributes(s.Attributes)
	if err != nil {
		return err
	}
	tzName, tzOffset := ddlutil.GetTimeZone(ctx)
	mvTableInfo.MaterializedView = &model.MaterializedViewInfo{
		BaseTableIDs:                    []int64{baseTableID},
		InitBuildState:                  model.MViewInitBuildBuilding,
		SQLContent:                      selectSQL,
		RefreshMethod:                   refreshMethod,
		RefreshStartWith:                refreshStartWith,
		RefreshNext:                     refreshNext,
		AlertWarningSec:                 alertWarningSec,
		AlertOverdueSec:                 alertOverdueSec,
		AlertRefreshFailed:              alertRefreshFailed,
		DefinitionSQLMode:               sessionVars.SQLMode,
		RefreshScheduleSQLMode:          sessionVars.SQLMode,
		DefinitionDivPrecisionIncrement: sessionVars.DivPrecisionIncrement,
		DefinitionTimeZone: model.TimeZoneLocation{
			Name:   tzName,
			Offset: tzOffset,
		},
	}

	// CREATE MATERIALIZED VIEW is submitted as reorg DDL: create table first, then initial build in reorg phase.
	involvingSchemas := []model.InvolvingSchemaInfo{
		{Database: schema.Name.L, Table: mvTableInfo.Name.L},
		{Database: schema.Name.L, Table: baseTableInfo.Name.L},
		{Database: schema.Name.L, Table: mlogTableInfo.Name.L},
	}
	if err := validateFK(is, nil, fkOpAdd{schema: schema.Name.L, tbl: mvTableInfo}); err != nil {
		return err
	}
	job := &model.Job{
		Version:             model.GetJobVerInUse(),
		SchemaID:            schema.ID,
		SchemaName:          schema.Name.L,
		TableName:           mvTableInfo.Name.L,
		Type:                model.ActionCreateMaterializedView,
		BinlogInfo:          &model.HistoryInfo{},
		InvolvingSchemaInfo: involvingSchemas,
		CDCWriteSource:      ctx.GetSessionVars().CDCWriteSource,
		SQLMode:             ctx.GetSessionVars().SQLMode,
		SessionVars:         make(map[string]string),
	}
	if err := initMaterializedViewReorgMetaFromVariables(job, ctx); err != nil {
		return err
	}
	if privilege.CanWriteReadOnlySchema(ctx, schema.Name.L) {
		job.SessionVars[mviewBuildReadOnlySchemaKey] = schema.Name.L
	}
	job.AddSystemVars(vardef.TiDBScatterRegion, getScatterScopeFromSessionctx(ctx))
	AddMViewExecutionSessionVarsToJob(job, sessionVars)
	jobW := NewJobWrapperWithArgs(job, &model.CreateMaterializedViewArgs{
		TableInfo:    mvTableInfo,
		MLogTableIDs: []int64{mlogTableInfo.ID},
	}, false)
	if err := e.DoDDLJobWrapper(ctx, jobW); err != nil {
		// A concurrent creator may have won after the existence precheck.
		if s.IfNotExists && infoschema.ErrTableExists.Equal(err) {
			sessionVars.StmtCtx.AppendNote(err)
			return nil
		}
		return errors.Trace(err)
	}

	var scatterScope string
	if val, ok := jobW.GetSystemVars(vardef.TiDBScatterRegion); ok {
		scatterScope = val
	}
	return errors.Trace(e.createTableWithInfoPost(ctx, mvTableInfo, jobW.SchemaID, scatterScope))
}

func (e *executor) getMaterializedViewSchema(ctx sessionctx.Context, tableName *ast.TableName) (infoschema.InfoSchema, ast.CIStr, error) {
	is := e.infoCache.GetLatest()
	schemaName := tableName.Schema
	if schemaName.O == "" {
		sessionVars := ctx.GetSessionVars() //nolint:forbidigo
		if sessionVars.CurrentDB == "" {
			return is, schemaName, errors.Trace(plannererrors.ErrNoDB)
		}
		schemaName = ast.NewCIStr(sessionVars.CurrentDB)
		tableName.Schema = schemaName
	}
	if _, ok := is.SchemaByName(schemaName); !ok {
		return is, schemaName, infoschema.ErrDatabaseNotExists.GenWithStackByArgs(schemaName)
	}
	return is, schemaName, nil
}

func (e *executor) DropMaterializedView(ctx sessionctx.Context, s *ast.DropMaterializedViewStmt) error {
	is, schemaName, err := e.getMaterializedViewSchema(ctx, s.ViewName)
	if err != nil {
		if s.IfExists && infoschema.ErrDatabaseNotExists.Equal(err) {
			appendDropMaterializedViewNotExistsNote(ctx, schemaName, s.ViewName.Name)
			return nil
		}
		return err
	}
	tbl, err := is.TableByName(e.ctx, schemaName, s.ViewName.Name)
	if err != nil {
		if s.IfExists && infoschema.ErrTableNotExists.Equal(err) {
			appendDropMaterializedViewNotExistsNote(ctx, schemaName, s.ViewName.Name)
			return nil
		}
		return err
	}
	if tbl.Meta().MaterializedView == nil {
		return dbterror.ErrWrongObject.GenWithStackByArgs(schemaName.O, s.ViewName.Name, "MATERIALIZED VIEW")
	}

	if err := checkBaseTableMaterializedViewDependencyConstraints(tbl.Meta(), "DROP MATERIALIZED VIEW"); err != nil {
		return err
	}

	dropStmt := &ast.DropTableStmt{IfExists: s.IfExists, Tables: []*ast.TableName{{Schema: schemaName, Name: s.ViewName.Name}}}
	return e.dropTableObject(ctx, dropStmt.Tables, dropStmt.IfExists, materializedViewObject, true)
}

func (e *executor) DropMaterializedViewLog(ctx sessionctx.Context, s *ast.DropMaterializedViewLogStmt) error {
	is, schemaName, err := e.getMaterializedViewSchema(ctx, s.Table)
	if err != nil {
		return err
	}
	baseTable, err := is.TableByName(e.ctx, schemaName, s.Table.Name)
	if err != nil {
		return err
	}
	if !isValidMaterializedViewLogBaseTable(schemaName.L, baseTable.Meta()) {
		return dbterror.ErrWrongObject.GenWithStackByArgs(schemaName, s.Table.Name, "BASE TABLE")
	}
	baseTableID := baseTable.Meta().ID

	// IF EXISTS only suppresses a missing derived MLog. A missing schema or base
	// table remains an error because it is required to resolve the logical target.
	mlogName := model.MaterializedViewLogTableName(baseTable.Meta().Name)
	mlogTable, err := is.TableByName(e.ctx, schemaName, mlogName)
	if err != nil {
		if s.IfExists && infoschema.ErrTableNotExists.Equal(err) {
			appendDropMaterializedViewNotExistsNote(ctx, schemaName, s.Table.Name)
			return nil
		}
		return err
	}
	if mlogTable.Meta().MaterializedViewLog == nil || mlogTable.Meta().MaterializedViewLog.BaseTableID != baseTableID {
		return dbterror.ErrWrongObject.GenWithStackByArgs(schemaName.O, mlogName, "MATERIALIZED VIEW LOG")
	}
	if hasMaterializedViewDependsOnMaterializedViewLog(mlogTable.Meta()) {
		return errDropMaterializedViewLogDependent(schemaName.O, s.Table.Name.O)
	}

	failpoint.InjectCall("afterCheckDropMaterializedViewLog")
	failpoint.Inject("pauseDropMaterializedViewLogAfterCheck", func() {})
	dropStmt := &ast.DropTableStmt{IfExists: s.IfExists, Tables: []*ast.TableName{{Schema: schemaName, Name: mlogName}}}
	return e.dropTableObject(ctx, dropStmt.Tables, dropStmt.IfExists, materializedViewLogObject, true)
}

func (e *executor) AlterMaterializedView(ctx sessionctx.Context, s *ast.AlterMaterializedViewStmt) error {
	is := e.infoCache.GetLatest()
	sessionVars := ctx.GetSessionVars() //nolint:forbidigo
	schemaName := s.ViewName.Schema
	if schemaName.O == "" {
		if sessionVars.CurrentDB == "" {
			return errors.Trace(plannererrors.ErrNoDB)
		}
		schemaName = ast.NewCIStr(sessionVars.CurrentDB)
		s.ViewName.Schema = schemaName
	}
	schema, ok := is.SchemaByName(schemaName)
	if !ok {
		return infoschema.ErrDatabaseNotExists.GenWithStackByArgs(schemaName)
	}
	tbl, err := is.TableByName(e.ctx, schemaName, s.ViewName.Name)
	if err != nil {
		return err
	}
	if tbl.Meta().MaterializedView == nil {
		return dbterror.ErrWrongObject.GenWithStackByArgs(schemaName.O, s.ViewName.Name, "MATERIALIZED VIEW")
	}

	for _, action := range s.Actions {
		switch action.Tp {
		case ast.AlterMaterializedViewActionComment:
			if _, err := validateCommentLength(sessionVars.StmtCtx.ErrCtx(), sessionVars.SQLMode, s.ViewName.Name.L, &action.Comment, dbterror.ErrTooLongTableComment); err != nil {
				return errors.Trace(err)
			}
		case ast.AlterMaterializedViewActionRefresh:
			if _, _, _, err := buildMViewRefreshMeta(ctx, action.Refresh); err != nil {
				return err
			}
		case ast.AlterMaterializedViewActionAttributes:
			if _, _, _, err := parseMViewAttributes(action.Attributes); err != nil {
				return err
			}
		default:
			return errors.Errorf("unknown alter materialized view action type: %d", action.Tp)
		}
	}

	for _, action := range s.Actions {
		switch action.Tp {
		case ast.AlterMaterializedViewActionComment:
			alterStmt := &ast.AlterTableStmt{
				Table: &ast.TableName{Schema: schemaName, Name: s.ViewName.Name},
				Specs: []*ast.AlterTableSpec{{
					Tp: ast.AlterTableOption,
					Options: []*ast.TableOption{{
						Tp:       ast.TableOptionComment,
						StrValue: action.Comment,
					}},
				}},
			}
			if err := e.alterTable(e.ctx, ctx, alterStmt, true); err != nil {
				return err
			}
		case ast.AlterMaterializedViewActionRefresh:
			if err := e.alterMaterializedViewRefresh(ctx, schema.ID, schemaName, s.ViewName.Name, tbl.Meta().ID, action.Refresh); err != nil {
				return err
			}
		case ast.AlterMaterializedViewActionAttributes:
			if err := e.alterMaterializedViewAttributes(ctx, schema.ID, schemaName, s.ViewName.Name, tbl.Meta().ID, action.Attributes); err != nil {
				return err
			}
		default:
			return errors.Errorf("unknown alter materialized view action type: %d", action.Tp)
		}
	}
	return nil
}

func (e *executor) AlterMaterializedViewLog(ctx sessionctx.Context, s *ast.AlterMaterializedViewLogStmt) error {
	is := e.infoCache.GetLatest()
	sessionVars := ctx.GetSessionVars() //nolint:forbidigo
	schemaName := s.Table.Schema
	if schemaName.O == "" {
		if sessionVars.CurrentDB == "" {
			return errors.Trace(plannererrors.ErrNoDB)
		}
		schemaName = ast.NewCIStr(sessionVars.CurrentDB)
		s.Table.Schema = schemaName
	}
	schema, ok := is.SchemaByName(schemaName)
	if !ok {
		return infoschema.ErrDatabaseNotExists.GenWithStackByArgs(schemaName)
	}
	baseTable, err := is.TableByName(e.ctx, schemaName, s.Table.Name)
	if err != nil {
		return err
	}
	if baseTable.Meta().IsView() || baseTable.Meta().IsSequence() || baseTable.Meta().TempTableType != model.TempTableNone {
		return dbterror.ErrWrongObject.GenWithStackByArgs(schemaName, s.Table.Name, "BASE TABLE")
	}
	baseTableID := baseTable.Meta().ID

	mlogName := model.MaterializedViewLogTableName(baseTable.Meta().Name)
	mlogTable, err := is.TableByName(e.ctx, schemaName, mlogName)
	if err != nil {
		return err
	}
	if mlogTable.Meta().MaterializedViewLog == nil || mlogTable.Meta().MaterializedViewLog.BaseTableID != baseTableID {
		return dbterror.ErrWrongObject.GenWithStackByArgs(schemaName.O, mlogName, "MATERIALIZED VIEW LOG")
	}

	addColumnActionCount := 0
	for _, action := range s.Actions {
		if action.Tp == ast.AlterMaterializedViewLogActionAddColumn {
			addColumnActionCount++
		}
	}
	if addColumnActionCount > 1 {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("ALTER MATERIALIZED VIEW LOG with multiple ADD COLUMN actions")
	}

	baseColMap := make(map[string]*model.ColumnInfo, len(baseTable.Meta().Columns))
	for _, col := range baseTable.Meta().Columns {
		if col.State != model.StatePublic {
			continue
		}
		baseColMap[col.Name.L] = col
	}
	mlogColSet := make(map[string]struct{}, len(mlogTable.Meta().Columns)+len(s.Actions))
	for _, col := range mlogTable.Meta().Columns {
		mlogColSet[col.Name.L] = struct{}{}
	}
	for _, action := range s.Actions {
		switch action.Tp {
		case ast.AlterMaterializedViewLogActionPurge:
			if _, _, _, err := buildMLogPurgeMeta(ctx, action.Purge); err != nil {
				return err
			}
		case ast.AlterMaterializedViewLogActionAddColumn:
			for _, col := range action.Cols {
				if _, exists := mlogColSet[col.L]; exists {
					return infoschema.ErrColumnExists.GenWithStackByArgs(col.O)
				}
				if baseColMap[col.L] == nil {
					return infoschema.ErrColumnNotExists.GenWithStackByArgs(col.O, s.Table.Name.O)
				}
				if err := checkMaterializedViewLogColumnSupportedForOp("ALTER MATERIALIZED VIEW LOG", baseColMap[col.L]); err != nil {
					return err
				}
				mlogColSet[col.L] = struct{}{}
			}
		default:
			return errors.Errorf("unknown alter materialized view log action type: %d", action.Tp)
		}
	}

	lastTrackedCol := ast.CIStr{}
	mlogInfo := mlogTable.Meta().MaterializedViewLog
	if len(mlogInfo.Columns) > 0 {
		lastTrackedCol = mlogInfo.Columns[len(mlogInfo.Columns)-1]
	}
	for _, action := range s.Actions {
		switch action.Tp {
		case ast.AlterMaterializedViewLogActionPurge:
			if err := e.alterMaterializedViewLogPurge(ctx, schema.ID, schemaName, mlogName, mlogTable.Meta().ID, action.Purge); err != nil {
				return err
			}
		case ast.AlterMaterializedViewLogActionAddColumn:
			baseCols := make([]*model.ColumnInfo, 0, len(action.Cols))
			for _, col := range action.Cols {
				baseCols = append(baseCols, baseColMap[col.L])
			}
			if err := e.addMaterializedViewLogColumns(ctx, schemaName, mlogName, baseCols, lastTrackedCol); err != nil {
				return err
			}
			if len(action.Cols) > 0 {
				lastTrackedCol = action.Cols[len(action.Cols)-1]
			}
		default:
			return errors.Errorf("unknown alter materialized view log action type: %d", action.Tp)
		}
	}
	return nil
}

func (e *executor) addMaterializedViewLogColumns(ctx sessionctx.Context, schemaName, mlogName ast.CIStr, baseCols []*model.ColumnInfo, afterCol ast.CIStr) error {
	if len(baseCols) == 0 {
		return nil
	}
	ident := ast.Ident{Schema: schemaName, Name: mlogName}
	// Each sub-job inserts after the same existing tracked column. Submit them in
	// reverse so the final public column order matches the ADD COLUMN list.
	specs := make([]*ast.AlterTableSpec, 0, len(baseCols))
	for i := len(baseCols) - 1; i >= 0; i-- {
		specs = append(specs, materializedViewLogColumnSpec(baseCols[i], afterCol))
	}
	if len(specs) == 1 {
		return e.addColumn(nil, ctx, ident, specs[0])
	}
	_, t, err := e.getSchemaAndTableByIdent(ident)
	if err != nil {
		return errors.Trace(err)
	}
	planner := newMultiSchemaPlanner(t.Meta())
	if err := planner.prepare(specs); err != nil {
		return err
	}
	return planner.execute(e.ctx, e, ctx, ident)
}

func materializedViewLogColumnSpec(baseCol *model.ColumnInfo, afterCol ast.CIStr) *ast.AlterTableSpec {
	ft := FieldTypeForMaterializedViewLogColumn(baseCol)
	spec := &ast.AlterTableSpec{
		Tp: ast.AlterTableAddColumns,
		NewColumns: []*ast.ColumnDef{{
			Name: &ast.ColumnName{Name: baseCol.Name},
			Tp:   &ft,
		}},
		Position: &ast.ColumnPosition{Tp: ast.ColumnPositionFirst},
	}
	if afterCol.L != "" {
		spec.Position = &ast.ColumnPosition{
			Tp:             ast.ColumnPositionAfter,
			RelativeColumn: &ast.ColumnName{Name: afterCol},
		}
	}
	return spec
}

func buildMaterializedViewLogInvolvingSchemaInfo(ctx context.Context, is infoschema.InfoSchema, schemaName string, mlogInfo *model.TableInfo) []model.InvolvingSchemaInfo {
	if mlogInfo == nil || mlogInfo.MaterializedViewLog == nil {
		return nil
	}
	involving := []model.InvolvingSchemaInfo{{Database: schemaName, Table: mlogInfo.Name.L}}
	return append(involving, buildMaterializedViewLogBaseInvolvingSchemaInfo(ctx, is, schemaName, mlogInfo)...)
}

func buildMaterializedViewLogBaseInvolvingSchemaInfo(ctx context.Context, is infoschema.InfoSchema, schemaName string, mlogInfo *model.TableInfo) []model.InvolvingSchemaInfo {
	if is == nil || mlogInfo == nil || mlogInfo.MaterializedViewLog == nil {
		return nil
	}
	baseTable, ok := is.TableByID(ctx, mlogInfo.MaterializedViewLog.BaseTableID)
	if !ok {
		return nil
	}
	return []model.InvolvingSchemaInfo{{Database: schemaName, Table: baseTable.Meta().Name.L}}
}

func (e *executor) alterMaterializedViewLogPurge(ctx sessionctx.Context, schemaID int64, schemaName, mlogName ast.CIStr, mlogID int64, purge *ast.MLogPurgeClause) error {
	sessionVars := ctx.GetSessionVars() //nolint:forbidigo
	purgeMethod, purgeStartWith, purgeNext, err := buildMLogPurgeMeta(ctx, purge)
	if err != nil {
		return err
	}
	updatePurgeSchedule := purge != nil && (purge.StartWith != nil || purge.Next != nil)

	job := &model.Job{
		Version:        model.GetJobVerInUse(),
		SchemaID:       schemaID,
		TableID:        mlogID,
		SchemaName:     schemaName.L,
		TableName:      mlogName.L,
		Type:           model.ActionAlterMaterializedViewLogPurge,
		BinlogInfo:     &model.HistoryInfo{},
		CDCWriteSource: sessionVars.CDCWriteSource,
		SQLMode:        sessionVars.SQLMode,
	}
	args := &model.AlterMaterializedViewLogPurgeArgs{
		PurgeMethod:          purgeMethod,
		PurgeStartWith:       purgeStartWith,
		PurgeNext:            purgeNext,
		PurgeScheduleSQLMode: sessionVars.SQLMode,
		UpdatePurgeSchedule:  updatePurgeSchedule,
	}
	if err := e.doDDLJob2(ctx, job, args); err != nil {
		return errors.Trace(err)
	}

	// Keep the DDL metadata update and the runtime schedule-info update deliberately
	// decoupled. Metadata is the source of truth and must not depend on schedule
	// evaluation or acquiring an info-table row lock held by a running purge. Errors
	// below therefore do not roll back the completed DDL job; lock contention becomes
	// a warning.
	kctx := kv.WithInternalSourceType(e.ctx, kv.InternalTxnDDL)
	ddlSess := sess.NewSession(ctx)
	nextPurgeUnixSeconds, shouldUpdateNextPurgeUnixSeconds, err := deriveMaterializedScheduleNextUnixSecondsForDDL(kctx, ddlSess, schemaName.O, mlogName.O, purgeStartWith, purgeNext, sessionVars.SQLMode, logAlterMaterializedViewLogPurgeNextUnixSecondsUpdateNull)
	if err != nil {
		return err
	}
	if !shouldUpdateNextPurgeUnixSeconds {
		return nil
	}
	return errors.Trace(e.updateMaterializedViewLogPurgeInfoNextUnixSeconds(ctx, mlogID, nextPurgeUnixSeconds))
}

func (e *executor) alterMaterializedViewRefresh(ctx sessionctx.Context, schemaID int64, schemaName, viewName ast.CIStr, mviewID int64, refresh *ast.MViewRefreshClause) error {
	sessionVars := ctx.GetSessionVars() //nolint:forbidigo
	refreshMethod, refreshStartWith, refreshNext, err := buildMViewRefreshMeta(ctx, refresh)
	if err != nil {
		return err
	}
	updateRefreshSchedule := refresh != nil && (refresh.StartWith != nil || refresh.Next != nil)

	job := &model.Job{
		Version:        model.GetJobVerInUse(),
		SchemaID:       schemaID,
		TableID:        mviewID,
		SchemaName:     schemaName.L,
		TableName:      viewName.L,
		Type:           model.ActionAlterMaterializedViewRefresh,
		BinlogInfo:     &model.HistoryInfo{},
		CDCWriteSource: sessionVars.CDCWriteSource,
		SQLMode:        sessionVars.SQLMode,
	}
	args := &model.AlterMaterializedViewRefreshArgs{
		RefreshMethod:          refreshMethod,
		RefreshStartWith:       refreshStartWith,
		RefreshNext:            refreshNext,
		RefreshScheduleSQLMode: sessionVars.SQLMode,
		UpdateRefreshSchedule:  updateRefreshSchedule,
	}
	if err := e.doDDLJob2(ctx, job, args); err != nil {
		return errors.Trace(err)
	}

	// Keep the DDL metadata update and the runtime schedule-info update deliberately
	// decoupled. Metadata is the source of truth and must not depend on schedule
	// evaluation or acquiring an info-table row lock held by a running refresh. Errors
	// below therefore do not roll back the completed DDL job; lock contention becomes
	// a warning.
	kctx := kv.WithInternalSourceType(e.ctx, kv.InternalTxnDDL)
	ddlSess := sess.NewSession(ctx)
	nextRefreshUnixSeconds, shouldUpdateNextRefreshUnixSeconds, err := deriveMaterializedScheduleNextUnixSecondsForDDL(kctx, ddlSess, schemaName.O, viewName.O, refreshStartWith, refreshNext, sessionVars.SQLMode, logAlterMaterializedViewRefreshNextUnixSecondsUpdateNull)
	if err != nil {
		return err
	}
	if !shouldUpdateNextRefreshUnixSeconds {
		return nil
	}
	updated, err := e.updateMaterializedViewRefreshInfoNextUnixSeconds(ctx, mviewID, nextRefreshUnixSeconds)
	if err != nil {
		return err
	}
	if updated && nextRefreshUnixSeconds == nil {
		if err := e.deleteMaterializedViewRefreshAlert(ctx, mviewID); err != nil {
			logutil.DDLLogger().Warn("alter materialized view refresh: failed to delete refresh alert after disabling schedule", zap.String("schemaName", schemaName.O), zap.String("tableName", viewName.O), zap.Int64("mviewID", mviewID), zap.Error(err))
		}
	}
	return nil
}

func (e *executor) alterMaterializedViewAttributes(ctx sessionctx.Context, schemaID int64, schemaName, viewName ast.CIStr, mviewID int64, attrs string) error {
	sessionVars := ctx.GetSessionVars() //nolint:forbidigo
	alertWarningSec, alertOverdueSec, alertRefreshFailed, err := parseMViewAttributes(attrs)
	if err != nil {
		return err
	}

	job := &model.Job{
		Version:        model.GetJobVerInUse(),
		SchemaID:       schemaID,
		TableID:        mviewID,
		SchemaName:     schemaName.L,
		TableName:      viewName.L,
		Type:           model.ActionAlterMaterializedViewAttributes,
		BinlogInfo:     &model.HistoryInfo{},
		CDCWriteSource: sessionVars.CDCWriteSource,
		SQLMode:        sessionVars.SQLMode,
	}
	args := &model.AlterMaterializedViewAttributesArgs{AlertWarningSec: alertWarningSec, AlertOverdueSec: alertOverdueSec, AlertRefreshFailed: alertRefreshFailed}
	return errors.Trace(e.doDDLJob2(ctx, job, args))
}

func (e *executor) updateMaterializedViewRefreshInfoNextUnixSeconds(ctx sessionctx.Context, mviewID int64, nextRefreshUnixSeconds *int64) (bool, error) {
	return e.bestEffortUpdateMaterializedScheduleInfoNextUnixSeconds(ctx, alterMaterializedScheduleInfoUnixSecondsUpdateSpec{
		operation:                  "alter materialized view refresh",
		infoTable:                  "mysql.tidb_mview_refresh_info",
		idColumn:                   "MVIEW_ID",
		objectID:                   mviewID,
		scheduleColumn:             "NEXT_REFRESH_UNIX_SECONDS",
		rowMissingErr:              "alter materialized view refresh: refresh info row missing in mysql.tidb_mview_refresh_info",
		tableNotExistsErrConverter: convertAlterMaterializedViewRefreshInfoTableNotExistsErr,
	}, nextRefreshUnixSeconds)
}

func (e *executor) deleteMaterializedViewRefreshAlert(ctx sessionctx.Context, mviewID int64) error {
	kctx := kv.WithInternalSourceType(e.ctx, kv.InternalTxnDDL)
	ddlSess, releaseInternalSession, err := e.newInternalMaterializedScheduleInfoUpdateSession(ctx)
	if err != nil {
		return err
	}
	defer releaseInternalSession()

	clearSQL := sqlescape.MustEscapeSQL("UPDATE mysql.tidb_mview_refresh_alert SET ALERT_LEVEL = NULL, UPDATE_TIME = NOW(6) WHERE MVIEW_ID = %? AND ALERT_LEVEL IS NOT NULL", mviewID)
	_, err = ddlSess.Execute(kctx, clearSQL, "alter-materialized-view-refresh-clear-alert-level")
	failpoint.Inject("mockDeleteMaterializedViewRefreshAlertTableNotExists", func(val failpoint.Value) {
		if val.(bool) {
			err = infoschema.ErrTableNotExists.GenWithStackByArgs("mysql", "tidb_mview_refresh_alert")
		}
	})
	if err == nil {
		deleteSQL := sqlescape.MustEscapeSQL("DELETE FROM mysql.tidb_mview_refresh_alert WHERE MVIEW_ID = %? AND REFRESH_FAILED IS NULL", mviewID)
		_, err = ddlSess.Execute(kctx, deleteSQL, "alter-materialized-view-refresh-delete-alert")
	}
	if err != nil {
		return errors.Trace(convertMViewRefreshAlertTableNotExistsErr(err, errors.New("alter materialized view refresh: required system table mysql.tidb_mview_refresh_alert does not exist")))
	}
	return nil
}

func buildDeleteMViewRefreshAlertSQL(mviewID int64) string {
	return sqlescape.MustEscapeSQL("DELETE FROM mysql.tidb_mview_refresh_alert WHERE MVIEW_ID = %?", mviewID)
}

func convertAlterMaterializedViewRefreshInfoTableNotExistsErr(err error) error {
	if infoschema.ErrTableNotExists.Equal(err) {
		return errors.New("alter materialized view refresh: required system table mysql.tidb_mview_refresh_info does not exist")
	}
	return err
}

func convertMViewRefreshAlertTableNotExistsErr(err error, tableMissingErr error) error {
	if infoschema.ErrTableNotExists.Equal(err) {
		return tableMissingErr
	}
	return err
}

func logAlterMaterializedViewRefreshNextUnixSecondsUpdateNull(mvSchemaName, mvTableName, nullExprClause, startExpr, nextExpr string) {
	if strings.TrimSpace(nextExpr) != "" {
		logutil.DDLLogger().Error("alter materialized view refresh: automatic refresh schedule disabled because schedule expression evaluated to NULL, updating NEXT_REFRESH_UNIX_SECONDS to NULL", zap.String("schemaName", mvSchemaName), zap.String("tableName", mvTableName), zap.String("nullExprClause", nullExprClause), zap.String("refreshStartWith", startExpr), zap.String("refreshNext", nextExpr))
		return
	}
	logutil.DDLLogger().Warn("alter materialized view refresh: schedule expression evaluated to NULL, updating NEXT_REFRESH_UNIX_SECONDS to NULL", zap.String("schemaName", mvSchemaName), zap.String("tableName", mvTableName), zap.String("nullExprClause", nullExprClause), zap.String("refreshStartWith", startExpr), zap.String("refreshNext", nextExpr))
}

func (e *executor) updateMaterializedViewLogPurgeInfoNextUnixSeconds(ctx sessionctx.Context, mlogID int64, nextPurgeUnixSeconds *int64) error {
	_, err := e.bestEffortUpdateMaterializedScheduleInfoNextUnixSeconds(ctx, alterMaterializedScheduleInfoUnixSecondsUpdateSpec{
		operation:                  "alter materialized view log purge",
		infoTable:                  "mysql.tidb_mlog_purge_info",
		idColumn:                   "MLOG_ID",
		objectID:                   mlogID,
		scheduleColumn:             "NEXT_PURGE_UNIX_SECONDS",
		rowMissingErr:              "alter materialized view log purge: purge info row missing in mysql.tidb_mlog_purge_info",
		tableNotExistsErrConverter: convertAlterMaterializedViewLogPurgeInfoTableNotExistsErr,
	}, nextPurgeUnixSeconds)
	return errors.Trace(err)
}

type alterMaterializedScheduleInfoUnixSecondsUpdateSpec struct {
	operation                  string
	infoTable                  string
	idColumn                   string
	objectID                   int64
	scheduleColumn             string
	rowMissingErr              string
	tableNotExistsErrConverter func(error) error
}

func (e *executor) newInternalMaterializedScheduleInfoUpdateSession(fallbackCtx sessionctx.Context) (*sess.Session, func(), error) {
	if e.sessPool == nil {
		return sess.NewSession(fallbackCtx), func() {}, nil
	}
	internalCtx, err := e.sessPool.Get()
	if err != nil {
		return nil, nil, errors.Trace(err)
	}
	return sess.NewSession(internalCtx), func() {
		e.sessPool.Put(internalCtx)
	}, nil
}

func (e *executor) bestEffortUpdateMaterializedScheduleInfoNextUnixSeconds(ctx sessionctx.Context, spec alterMaterializedScheduleInfoUnixSecondsUpdateSpec, nextUnixSeconds *int64) (bool, error) {
	kctx := kv.WithInternalSourceType(e.ctx, kv.InternalTxnDDL)
	ddlSess, releaseInternalSession, err := e.newInternalMaterializedScheduleInfoUpdateSession(ctx)
	if err != nil {
		return false, err
	}
	defer releaseInternalSession()
	if err := ddlSess.BeginPessimistic(kctx); err != nil {
		return false, errors.Trace(err)
	}
	committed := false
	defer func() {
		if !committed {
			ddlSess.Rollback()
		}
	}()

	lockSQL := fmt.Sprintf("SELECT 1 FROM %s WHERE %s = %%? LIMIT 1 FOR UPDATE WAIT %d", spec.infoTable, spec.idColumn, alterMaterializedScheduleInfoUpdateLockWaitTimeoutSec)
	rows, err := ddlSess.Execute(kctx, lockSQL, spec.operation+"-lock-info-row", spec.objectID)
	if err != nil {
		if isAlterMaterializedScheduleInfoUpdateLockContentionErr(err) {
			appendAlterMaterializedScheduleInfoUpdateWarning(ctx, spec)
			return false, nil
		}
		return false, errors.Trace(spec.tableNotExistsErrConverter(err))
	}
	if len(rows) == 0 {
		return false, errors.New(spec.rowMissingErr)
	}

	var nextUnixSecondsArg any
	if nextUnixSeconds != nil {
		nextUnixSecondsArg = *nextUnixSeconds
	}
	updateSQL := fmt.Sprintf("UPDATE %s SET %s = %%? WHERE %s = %%?", spec.infoTable, spec.scheduleColumn, spec.idColumn)
	if _, err := ddlSess.Execute(kctx, updateSQL, spec.operation+"-update-schedule-unix-seconds", nextUnixSecondsArg, spec.objectID); err != nil {
		if isAlterMaterializedScheduleInfoUpdateLockContentionErr(err) {
			appendAlterMaterializedScheduleInfoUpdateWarning(ctx, spec)
			return false, nil
		}
		return false, errors.Trace(spec.tableNotExistsErrConverter(err))
	}
	if err := ddlSess.Commit(kctx); err != nil {
		if isAlterMaterializedScheduleInfoUpdateLockContentionErr(err) {
			appendAlterMaterializedScheduleInfoUpdateWarning(ctx, spec)
			return false, nil
		}
		return false, errors.Trace(err)
	}
	committed = true
	return true, nil
}

func isAlterMaterializedScheduleInfoUpdateLockContentionErr(err error) bool {
	return storeerr.ErrLockWaitTimeout.Equal(err) || exeerrors.ErrDeadlock.Equal(err) || kv.ErrWriteConflict.Equal(err)
}

func appendAlterMaterializedScheduleInfoUpdateWarning(ctx sessionctx.Context, spec alterMaterializedScheduleInfoUnixSecondsUpdateSpec) {
	sessionVars := ctx.GetSessionVars() //nolint:forbidigo
	sessionVars.StmtCtx.AppendWarning(errors.NewNoStackErrorf("%s: metadata updated but failed to update %s.%s within %ds due to row lock contention; please retry later if immediate reschedule is needed", spec.operation, spec.infoTable, spec.scheduleColumn, alterMaterializedScheduleInfoUpdateLockWaitTimeoutSec))
}

func convertAlterMaterializedViewLogPurgeInfoTableNotExistsErr(err error) error {
	if infoschema.ErrTableNotExists.Equal(err) {
		return errors.New("alter materialized view log purge: required system table mysql.tidb_mlog_purge_info does not exist")
	}
	return err
}

func logAlterMaterializedViewLogPurgeNextUnixSecondsUpdateNull(mlogSchemaName, mlogTableName, nullExprClause, startExpr, nextExpr string) {
	if strings.TrimSpace(nextExpr) != "" {
		logutil.DDLLogger().Error("alter materialized view log purge: automatic purge schedule disabled because schedule expression evaluated to NULL, updating NEXT_PURGE_UNIX_SECONDS to NULL", zap.String("schemaName", mlogSchemaName), zap.String("tableName", mlogTableName), zap.String("nullExprClause", nullExprClause), zap.String("purgeStartWith", startExpr), zap.String("purgeNext", nextExpr))
		return
	}
	logutil.DDLLogger().Warn("alter materialized view log purge: schedule expression evaluated to NULL, updating NEXT_PURGE_UNIX_SECONDS to NULL", zap.String("schemaName", mlogSchemaName), zap.String("tableName", mlogTableName), zap.String("nullExprClause", nullExprClause), zap.String("purgeStartWith", startExpr), zap.String("purgeNext", nextExpr))
}

func appendDropMaterializedViewNotExistsNote(ctx sessionctx.Context, schemaName, tableName ast.CIStr) {
	ctx.GetSessionVars().StmtCtx.AppendNote(infoschema.ErrTableDropExists.FastGenByArgs( //nolint:forbidigo
		ast.Ident{Schema: schemaName, Name: tableName}.String(),
	))
}

func initMaterializedViewReorgMetaFromVariables(job *model.Job, sctx sessionctx.Context) error {
	m := NewDDLReorgMeta(sctx)
	sessionVars := sctx.GetSessionVars() //nolint:forbidigo
	if sv, ok := sessionVars.GetSystemVar(vardef.TiDBDDLReorgWorkerCount); ok {
		m.SetConcurrency(variable.TidbOptInt(sv, 0))
	}
	if sv, ok := sessionVars.GetSystemVar(vardef.TiDBDDLReorgBatchSize); ok {
		m.SetBatchSize(variable.TidbOptInt(sv, 0))
	}
	m.SetMaxWriteSpeed(int(vardef.DDLReorgMaxWriteSpeed.Load()))
	job.ReorgMeta = m
	return nil
}

func buildMLogPurgeMeta(sctx sessionctx.Context, purge *ast.MLogPurgeClause) (method, startWith, next string, _ error) {
	if purge == nil {
		return "", "", "", nil
	}
	if purge.Immediate {
		return "", "", "", dbterror.ErrGeneralUnsupportedDDL.GenWithStack("PURGE IMMEDIATE is not supported for ALTER MATERIALIZED VIEW LOG")
	}

	method = "DEFERRED"
	if purge.StartWith != nil {
		s, err := BuildAndValidateMViewScheduleExpr(sctx, purge.StartWith, "PURGE START WITH")
		if err != nil {
			return "", "", "", err
		}
		startWith = s
	}
	if purge.Next != nil {
		s, err := BuildAndValidateMViewScheduleExpr(sctx, purge.Next, "PURGE NEXT")
		if err != nil {
			return "", "", "", err
		}
		next = s
	}
	return method, startWith, next, nil
}

// BuildMLogAccumulationAlertRows validates the ALERT ROWS clause and returns the persisted threshold.
// nil means the CREATE statement did not specify ALERT ROWS.
func BuildMLogAccumulationAlertRows(alert *ast.MLogAccumulationAlertClause) (*uint64, error) {
	if alert == nil {
		return nil, nil
	}
	if alert.Rows < 0 {
		return nil, errors.Errorf("invalid ALERT ROWS value: %d (must be non-negative)", alert.Rows)
	}
	rows := uint64(alert.Rows)
	return &rows, nil
}

func buildMViewRefreshMeta(sctx sessionctx.Context, refresh *ast.MViewRefreshClause) (method, startWith, next string, _ error) {
	if refresh == nil {
		return "FAST", "", "", nil
	}
	switch refresh.Method {
	case ast.MViewRefreshMethodFast:
		method = "FAST"
		if refresh.StartWith != nil {
			s, err := BuildAndValidateMViewScheduleExpr(sctx, refresh.StartWith, "REFRESH START WITH")
			if err != nil {
				return "", "", "", err
			}
			startWith = s
		}
		if refresh.Next != nil {
			s, err := BuildAndValidateMViewScheduleExpr(sctx, refresh.Next, "REFRESH NEXT")
			if err != nil {
				return "", "", "", err
			}
			next = s
		}
		return method, startWith, next, nil
	default:
		return "", "", "", errors.New("unknown refresh method")
	}
}

func parseMViewAttributes(attrs string) (alertWarningSec, alertOverdueSec int64, alertRefreshFailed bool, err error) {
	attrs = strings.TrimSpace(attrs)
	if attrs == "" {
		return 0, 0, false, nil
	}

	seen := make(map[string]struct{}, 3)
	for _, rawKV := range strings.Split(attrs, ",") {
		kv := strings.TrimSpace(rawKV)
		if kv == "" {
			return 0, 0, false, errors.New("invalid ATTRIBUTES format: empty key-value pair")
		}
		pos := strings.Index(kv, "=")
		if pos <= 0 || pos >= len(kv)-1 {
			return 0, 0, false, errors.Errorf("invalid ATTRIBUTES format: %q", kv)
		}
		key := strings.ToLower(strings.TrimSpace(kv[:pos]))
		valStr := strings.TrimSpace(kv[pos+1:])
		if key == "" || valStr == "" {
			return 0, 0, false, errors.Errorf("invalid ATTRIBUTES format: %q", kv)
		}
		if _, ok := seen[key]; ok {
			return 0, 0, false, errors.Errorf("duplicate ATTRIBUTES key: %s", key)
		}
		seen[key] = struct{}{}

		switch key {
		case mviewAttrAlertWarning:
			val, convErr := strconv.ParseInt(valStr, 10, 64)
			if convErr != nil || val < 0 {
				return 0, 0, false, errors.Errorf("invalid ATTRIBUTES value for %s: %s (must be non-negative integer seconds)", key, valStr)
			}
			alertWarningSec = val
		case mviewAttrAlertOverdue:
			val, convErr := strconv.ParseInt(valStr, 10, 64)
			if convErr != nil || val < 0 {
				return 0, 0, false, errors.Errorf("invalid ATTRIBUTES value for %s: %s (must be non-negative integer seconds)", key, valStr)
			}
			alertOverdueSec = val
		case mviewAttrAlertRefreshFailed:
			switch strings.ToLower(valStr) {
			case "yes":
				alertRefreshFailed = true
			case "no":
				alertRefreshFailed = false
			default:
				return 0, 0, false, errors.Errorf("invalid ATTRIBUTES value for %s: %s (must be yes or no)", key, valStr)
			}
		default:
			return 0, 0, false, errors.Errorf("unsupported ATTRIBUTES key: %s", key)
		}
	}

	if alertWarningSec > 0 && alertOverdueSec > 0 && alertWarningSec > alertOverdueSec {
		return 0, 0, false, errors.Errorf("invalid ATTRIBUTES: %s (%d) must be less than or equal to %s (%d)",
			mviewAttrAlertWarning, alertWarningSec, mviewAttrAlertOverdue, alertOverdueSec)
	}
	return alertWarningSec, alertOverdueSec, alertRefreshFailed, nil
}

type mviewGroupByInfo struct {
	SelectIdx int
	NotNull   bool
}

type mviewQueryAnalysis struct {
	GroupByInfos []mviewGroupByInfo
	GroupByCols  []string
	HasSum       bool
	HasMinOrMax  bool
}

func validateCreateMaterializedViewQuery(
	sctx sessionctx.Context,
	baseTableName *ast.TableName,
	baseTableInfo *model.TableInfo,
	mlogColumns []ast.CIStr,
	selectNode ast.ResultSetNode,
) (*mviewQueryAnalysis, error) {
	sel, ok := selectNode.(*ast.SelectStmt)
	if !ok {
		return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW only supports SELECT statement")
	}

	fromTbl, fromAlias, err := extractSingleTableNameAndAliasFromSelect(sel)
	if err != nil {
		return nil, err
	}
	if fromTbl.Schema.L == "" {
		fromTbl.Schema = baseTableName.Schema
	}
	if fromTbl.Schema.L != baseTableName.Schema.L || fromTbl.Name.L != baseTableName.Name.L {
		return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW only supports a single base table")
	}
	if err := mviewutil.CheckMaterializedViewSelect(sel); err != nil {
		return nil, err
	}

	if sel.GroupBy == nil || len(sel.GroupBy.Items) == 0 {
		return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW requires GROUP BY clause")
	}
	if sel.GroupBy.Rollup {
		return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support GROUP BY WITH ROLLUP")
	}
	if sel.Having != nil {
		return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support HAVING clause")
	}
	if sel.OrderBy != nil {
		return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support ORDER BY clause")
	}
	if sel.Limit != nil {
		return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support LIMIT clause")
	}
	if sel.Distinct {
		return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support SELECT DISTINCT")
	}

	baseColMap := make(map[string]*model.ColumnInfo, len(baseTableInfo.Columns))
	for _, c := range baseTableInfo.Columns {
		baseColMap[c.Name.L] = c
	}

	mlogColSet := make(map[string]struct{}, len(mlogColumns))
	for _, c := range mlogColumns {
		mlogColSet[c.L] = struct{}{}
	}

	groupBySet := make(map[string]struct{}, len(sel.GroupBy.Items))
	groupByCols := make([]string, 0, len(sel.GroupBy.Items))
	groupByNotNull := make(map[string]bool, len(sel.GroupBy.Items))
	countExprCols := make(map[string]struct{})
	sumExprCols := make(map[string]struct{})
	avgExprCols := make(map[string]struct{})
	nullableSumCols := make(map[string]struct{})
	usedCols := make(map[string]struct{}, 8)

	for _, item := range sel.GroupBy.Items {
		colExpr, ok := item.Expr.(*ast.ColumnNameExpr)
		if !ok {
			return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("GROUP BY expression is not supported in CREATE MATERIALIZED VIEW")
		}
		colName, err := resolveMViewColumnName(colExpr.Name, baseTableName, fromAlias, baseColMap)
		if err != nil {
			return nil, err
		}
		if _, exists := groupBySet[colName]; exists {
			return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("duplicate GROUP BY column is not supported in CREATE MATERIALIZED VIEW")
		}
		baseCol := baseColMap[colName]
		groupBySet[colName] = struct{}{}
		groupByCols = append(groupByCols, colName)
		groupByNotNull[colName] = mysql.HasNotNullFlag(baseCol.GetFlag())
		usedCols[colName] = struct{}{}
	}

	if sel.Where != nil {
		expr, err := buildMViewSingleTableExpr(sctx, baseTableName, fromAlias, baseTableInfo, sel.Where)
		if err != nil {
			return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW WHERE clause is not supported")
		}
		if expression.CheckNonDeterministic(expr) {
			return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW WHERE clause must be deterministic")
		}
		for _, col := range collectColumnNamesInExpr(sel.Where) {
			colName, err := resolveMViewColumnName(col, baseTableName, fromAlias, baseColMap)
			if err != nil {
				return nil, err
			}
			usedCols[colName] = struct{}{}
		}
	}

	selectColIdx := make(map[string]int, len(sel.Fields.Fields))
	hasCountStarOrOne := false
	hasSum := false
	hasMinOrMax := false
	for i, f := range sel.Fields.Fields {
		if f.WildCard != nil {
			return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support wildcard select field")
		}
		switch expr := f.Expr.(type) {
		case *ast.ColumnNameExpr:
			colName, err := resolveMViewColumnName(expr.Name, baseTableName, fromAlias, baseColMap)
			if err != nil {
				return nil, err
			}
			if _, ok := groupBySet[colName]; !ok {
				return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("non-aggregated column must appear in GROUP BY clause")
			}
			if _, exists := selectColIdx[colName]; exists {
				return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("duplicate GROUP BY column in SELECT list is not supported in CREATE MATERIALIZED VIEW")
			}
			selectColIdx[colName] = i
			usedCols[colName] = struct{}{}
		case *ast.AggregateFuncExpr:
			if expr.Distinct {
				return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support DISTINCT aggregate function")
			}
			aggFunc := strings.ToLower(expr.F)
			switch aggFunc {
			case ast.AggFuncCount:
				if len(expr.Args) != 1 {
					return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("count(*)/count(1) must have exactly one argument in CREATE MATERIALIZED VIEW")
				}
				if argCol, ok := expr.Args[0].(*ast.ColumnNameExpr); ok {
					// count(column) is supported.
					colName, err := resolveMViewColumnName(argCol.Name, baseTableName, fromAlias, baseColMap)
					if err != nil {
						return nil, err
					}
					countExprCols[colName] = struct{}{}
					usedCols[colName] = struct{}{}
					continue
				}
				if expr.Args[0] == nil {
					hasCountStarOrOne = true
					continue
				}
				if !isCountStarOrOne(expr.Args[0]) {
					return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW only supports count(*)/count(1)")
				}
				hasCountStarOrOne = true
			case ast.AggFuncSum, ast.AggFuncMin, ast.AggFuncMax, ast.AggFuncAvg:
				if len(expr.Args) != 1 {
					return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("aggregate function must have exactly one argument in CREATE MATERIALIZED VIEW")
				}
				argCol, ok := expr.Args[0].(*ast.ColumnNameExpr)
				if !ok {
					return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("aggregate function only supports column argument in CREATE MATERIALIZED VIEW")
				}
				colName, err := resolveMViewColumnName(argCol.Name, baseTableName, fromAlias, baseColMap)
				if err != nil {
					return nil, err
				}
				baseCol := baseColMap[colName]
				if aggFunc == ast.AggFuncSum {
					hasSum = true
					sumExprCols[colName] = struct{}{}
					tp := baseCol.GetType()
					if types.IsTypeTime(tp) || tp == mysql.TypeDuration {
						return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support SUM on DATE/DATETIME/TIMESTAMP/TIME column")
					}
					if !mysql.HasNotNullFlag(baseCol.GetFlag()) {
						nullableSumCols[colName] = struct{}{}
					}
				}
				if aggFunc == ast.AggFuncAvg {
					baseColType := baseCol.GetType()
					switch baseColType {
					case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong, mysql.TypeNewDecimal:
					case mysql.TypeFloat, mysql.TypeDouble:
						// A fixed-scale floating-point SUM is rounded before the next FAST refresh.
						if baseCol.GetDecimal() != types.UnspecifiedLength {
							return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW AVG does not support FLOAT(M,D) or DOUBLE(M,D)")
						}
					default:
						return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(
							fmt.Sprintf("CREATE MATERIALIZED VIEW AVG does not support column type %d", baseColType),
						)
					}
					avgExprCols[colName] = struct{}{}
				}
				if aggFunc == ast.AggFuncMin || aggFunc == ast.AggFuncMax {
					hasMinOrMax = true
				}
				usedCols[colName] = struct{}{}
			default:
				return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("unsupported aggregate function in CREATE MATERIALIZED VIEW: agg %s", expr.F)
			}
		default:
			return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("unsupported SELECT expression in CREATE MATERIALIZED VIEW")
		}
	}
	if !hasCountStarOrOne {
		return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW must contain count(*)/count(1)")
	}
	for colName := range nullableSumCols {
		if _, ok := countExprCols[colName]; !ok {
			return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack(
				fmt.Sprintf("CREATE MATERIALIZED VIEW SUM on nullable column %s requires matching COUNT(%s) in SELECT list", colName, colName),
			)
		}
	}
	for colName := range avgExprCols {
		if _, ok := sumExprCols[colName]; !ok {
			return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(
				fmt.Sprintf("unsupported aggregate function: CREATE MATERIALIZED VIEW AVG on column %s requires matching SUM(%s) in SELECT list", colName, colName),
			)
		}
	}

	groupByInfos := make([]mviewGroupByInfo, 0, len(sel.GroupBy.Items))
	for _, item := range sel.GroupBy.Items {
		colExpr := item.Expr.(*ast.ColumnNameExpr)
		colName, err := resolveMViewColumnName(colExpr.Name, baseTableName, fromAlias, baseColMap)
		if err != nil {
			return nil, err
		}
		idx, ok := selectColIdx[colName]
		if !ok {
			return nil, errors.Errorf("GROUP BY column %s must appear in SELECT list", colExpr.Name.Name.O)
		}
		groupByInfos = append(groupByInfos, mviewGroupByInfo{SelectIdx: idx, NotNull: groupByNotNull[colName]})
	}

	if hasMinOrMax && !hasVisiblePublicIndexWithPrefixCoveringGroupByColumns(baseTableInfo, groupByCols, "") {
		return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW with MIN/MAX requires base table index whose leading columns cover all GROUP BY columns")
	}

	for colName := range usedCols {
		if _, ok := mlogColSet[colName]; !ok {
			return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack(fmt.Sprintf("materialized view log does not contain column %s", colName))
		}
	}
	if err := mviewutil.CheckVirtualColumnDefaults(baseColMap, usedCols); err != nil {
		return nil, err
	}

	return &mviewQueryAnalysis{
		GroupByInfos: groupByInfos,
		GroupByCols:  groupByCols,
		HasSum:       hasSum,
		HasMinOrMax:  hasMinOrMax,
	}, nil
}

func extractSingleTableNameFromSelect(sel *ast.SelectStmt) (*ast.TableName, error) {
	tbl, _, err := extractSingleTableNameAndAliasFromSelect(sel)
	return tbl, err
}

func extractSingleTableNameAndAliasFromSelect(sel *ast.SelectStmt) (*ast.TableName, ast.CIStr, error) {
	if sel.From == nil || sel.From.TableRefs == nil || sel.From.TableRefs.Left == nil || sel.From.TableRefs.Right != nil {
		return nil, ast.CIStr{}, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW only supports a single base table")
	}
	ts, ok := sel.From.TableRefs.Left.(*ast.TableSource)
	if !ok {
		return nil, ast.CIStr{}, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW only supports a single base table")
	}
	tbl, ok := ts.Source.(*ast.TableName)
	if !ok {
		return nil, ast.CIStr{}, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW only supports a single base table")
	}
	return tbl, ts.AsName, nil
}

func buildMViewSingleTableExpr(
	sctx sessionctx.Context, baseTableName *ast.TableName, fromAlias ast.CIStr,
	baseTableInfo *model.TableInfo, expr ast.ExprNode, opts ...expression.BuildOption,
) (expression.Expression, error) {
	resolveTableName := baseTableName.Name
	if fromAlias.L != "" {
		resolveTableName = fromAlias
	}
	cols, names, err := expression.ColumnInfos2ColumnsAndNames(sctx.GetExprCtx(), baseTableName.Schema, resolveTableName, baseTableInfo.Cols(), baseTableInfo)
	if err != nil {
		return nil, err
	}
	opts = append(opts, expression.WithInputSchemaAndNames(expression.NewSchema(cols...), names, baseTableInfo))
	return expression.BuildSimpleExpr(sctx.GetExprCtx(), expr, opts...)
}

func resolveMViewColumnName(col *ast.ColumnName, baseTableName *ast.TableName, fromAlias ast.CIStr, baseColMap map[string]*model.ColumnInfo) (string, error) {
	if col == nil {
		return "", dbterror.ErrGeneralUnsupportedDDL.GenWithStack("column reference is nil in CREATE MATERIALIZED VIEW")
	}
	if col.Schema.L != "" && col.Schema.L != baseTableName.Schema.L {
		return "", infoschema.ErrColumnNotExists.GenWithStackByArgs(col.Name.O, baseTableName.Name.O)
	}
	if col.Table.L != "" {
		if col.Table.L != baseTableName.Name.L && (fromAlias.L == "" || col.Table.L != fromAlias.L) {
			return "", infoschema.ErrColumnNotExists.GenWithStackByArgs(col.Name.O, baseTableName.Name.O)
		}
	}
	colName := col.Name.L
	if _, ok := baseColMap[colName]; !ok {
		return "", infoschema.ErrColumnNotExists.GenWithStackByArgs(col.Name.O, baseTableName.Name.O)
	}
	return colName, nil
}

type mviewCurrentTimeChecker struct {
	hasCurrentTime bool
}

func (c *mviewCurrentTimeChecker) Enter(node ast.Node) bool {
	if fn, ok := node.(*ast.FuncCallExpr); ok {
		switch fn.FnName.L {
		case ast.Now, ast.CurrentTimestamp, ast.LocalTime, ast.LocalTimestamp,
			ast.Curdate, ast.CurrentDate, ast.UTCDate,
			ast.Curtime, ast.CurrentTime, ast.UTCTime, ast.UTCTimestamp, ast.Sysdate,
			ast.TiDBCurrentTso:
			c.hasCurrentTime = true
		case ast.UnixTimestamp:
			c.hasCurrentTime = len(fn.Args) == 0
		}
	}
	return c.hasCurrentTime
}

func (c *mviewCurrentTimeChecker) Leave(ast.Node) bool {
	return !c.hasCurrentTime
}

func collectColumnNamesInExpr(expr ast.ExprNode) []*ast.ColumnName {
	collector := &columnNameCollector{cols: make([]*ast.ColumnName, 0, 8)}
	ast.Walk(expr, collector)
	return collector.cols
}

type columnNameCollector struct {
	cols []*ast.ColumnName
}

func (c *columnNameCollector) Enter(n ast.Node) bool {
	if x, ok := n.(*ast.ColumnNameExpr); ok {
		c.cols = append(c.cols, x.Name)
	}
	return false
}

func (*columnNameCollector) Leave(ast.Node) bool { return true }

func isCountStarOrOne(arg ast.ExprNode) bool {
	v, ok := arg.(*driver.ValueExpr)
	return ok && v.Kind() == types.KindInt64 && v.GetInt64() == 1
}

func hasIndexWithPrefixCoveringGroupByColumns(baseTableInfo *model.TableInfo, groupByCols []string) bool {
	return mviewutil.HasIndexWithPrefixCoveringColumns(baseTableInfo, groupByCols, "", false)
}

func hasVisiblePublicIndexWithPrefixCoveringGroupByColumns(
	baseTableInfo *model.TableInfo,
	groupByCols []string,
	excludedIndexName string,
) bool {
	return mviewutil.HasIndexWithPrefixCoveringColumns(baseTableInfo, groupByCols, excludedIndexName, true)
}

func analyzeStoredMaterializedViewQuery(
	sctx sessionctx.Context,
	baseTableName *ast.TableName,
	baseTableInfo *model.TableInfo,
	mlogColumns []ast.CIStr,
	sql string,
) (*mviewQueryAnalysis, error) {
	charset, collation := "", ""
	p := parser.New()
	if sctx != nil {
		sessionVars := sctx.GetSessionVars() //nolint:forbidigo
		if sessionVars != nil {
			charset, collation = sessionVars.GetCharsetInfo()
			p.SetParserConfig(sessionVars.BuildParserConfig())
		}
	}
	stmt, err := p.ParseOneStmt(sql, charset, collation)
	if err != nil {
		return nil, err
	}
	sel, ok := stmt.(*ast.SelectStmt)
	if !ok {
		return nil, errors.Errorf("expected select statement, got %T", stmt)
	}
	return validateCreateMaterializedViewQuery(sctx, baseTableName, baseTableInfo, mlogColumns, sel)
}

func restoreNodeToCanonicalSQL(node ast.Node) (string, error) {
	var sb strings.Builder
	rctx := format.NewRestoreCtx(format.DefaultRestoreFlags|format.RestoreStringWithoutCharset, &sb)
	if err := node.Restore(rctx); err != nil {
		return "", err
	}
	return sb.String(), nil
}

func normalizeMVDefinitionHintDBNames(node ast.Node, defaultDB ast.CIStr) {
	if node == nil || defaultDB.L == "" {
		return
	}
	ast.Walk(node, &mvDefinitionHintDBNameNormalizer{defaultDB: defaultDB})
}

type mvDefinitionHintDBNameNormalizer struct {
	defaultDB ast.CIStr
}

func (v *mvDefinitionHintDBNameNormalizer) Enter(node ast.Node) bool {
	hint, ok := node.(*ast.TableOptimizerHint)
	if !ok {
		return false
	}
	for i := range hint.Tables {
		if hint.Tables[i].DBName.L == "" {
			hint.Tables[i].DBName = v.defaultDB
		}
	}
	return true
}

func (*mvDefinitionHintDBNameNormalizer) Leave(ast.Node) bool {
	return true
}

// CreateMaterializedViewShadowTable creates the protected physical table used
// as the build target for a complete out-of-place refresh.
func (e *executor) CreateMaterializedViewShadowTable(
	ctx sessionctx.Context,
	schemaID int64,
	schemaName ast.CIStr,
	shadowTableInfo *model.TableInfo,
) error {
	if shadowTableInfo == nil || shadowTableInfo.MaterializedViewShadow == nil {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view shadow table: invalid shadow metadata")
	}
	if shadowTableInfo.MaterializedViewShadow.SourceMViewID == 0 {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view shadow table: invalid source materialized view id")
	}
	involvingSchemas := []model.InvolvingSchemaInfo{{Database: schemaName.L, Table: shadowTableInfo.Name.L}}
	sessionVars := ctx.GetSessionVars() //nolint:forbidigo
	refreshTargetName := shadowTableInfo.Name
	is := e.infoCache.GetLatest()
	if sourceMView, ok := is.TableByID(e.ctx, shadowTableInfo.MaterializedViewShadow.SourceMViewID); ok {
		if err := checkTableModeIsNormal(sourceMView.Meta()); err != nil {
			return err
		}
		refreshTargetName = sourceMView.Meta().Name
		involvingSchemas = append(involvingSchemas, model.InvolvingSchemaInfo{Database: schemaName.L, Table: sourceMView.Meta().Name.L, Mode: model.SharedInvolving})
	}
	if err := validateFK(is, nil, fkOpAdd{schema: schemaName.L, tbl: shadowTableInfo}); err != nil {
		return err
	}
	job := &model.Job{
		Version: model.GetJobVerInUse(), SchemaID: schemaID, SchemaName: schemaName.L,
		TableName: shadowTableInfo.Name.L, Type: model.ActionCreateMaterializedViewShadow,
		BinlogInfo: &model.HistoryInfo{}, CDCWriteSource: sessionVars.CDCWriteSource,
		InvolvingSchemaInfo: involvingSchemas, SQLMode: sessionVars.SQLMode,
		SessionVars: make(map[string]string),
	}
	job.AddSystemVars(vardef.TiDBScatterRegion, getScatterScopeFromSessionctx(ctx))
	jobW := NewJobWrapperWithArgs(job, &model.CreateTableArgs{TableInfo: shadowTableInfo, FKCheck: sessionVars.ForeignKeyChecks}, false)
	originQuery := ctx.Value(sessionctx.QueryString)
	ctx.SetValue(sessionctx.QueryString, sqlescape.MustEscapeSQL("REFRESH MATERIALIZED VIEW %n.%n COMPLETE OUT OF PLACE", schemaName.O, refreshTargetName.O))
	defer ctx.SetValue(sessionctx.QueryString, originQuery)
	if err := e.DoDDLJobWrapper(ctx, jobW); err != nil {
		return errors.Trace(err)
	}
	var scatterScope string
	if val, ok := jobW.GetSystemVars(vardef.TiDBScatterRegion); ok {
		scatterScope = val
	}
	return errors.Trace(e.createTableWithInfoPost(ctx, shadowTableInfo, schemaID, scatterScope))
}

func isMaterializedViewShadowTableExpired(name string, now time.Time) bool {
	// Generated shadow names are __mv_shadow_<mviewID>_<UnixNano>.
	suffix, ok := strings.CutPrefix(name, mviewutil.ShadowTablePrefix)
	if !ok {
		return false
	}
	_, timestamp, ok := strings.Cut(suffix, "_")
	if !ok {
		return false
	}
	createdNano, err := strconv.ParseInt(timestamp, 10, 64)
	return err == nil && createdNano > 0 && createdNano <= now.Add(-mviewShadowTableRetention).UnixNano()
}

// DropMaterializedViewShadowTable submits the protected shadow-table cleanup job.
func (e *executor) DropMaterializedViewShadowTable(ctx sessionctx.Context, schemaName, shadowName ast.CIStr) error {
	originQuery := ctx.Value(sessionctx.QueryString)
	ctx.SetValue(
		sessionctx.QueryString,
		sqlescape.MustEscapeSQL("DROP TABLE IF EXISTS %n.%n", schemaName.O, shadowName.O),
	)
	defer ctx.SetValue(sessionctx.QueryString, originQuery)
	return e.dropTableObject(ctx, []*ast.TableName{{Schema: schemaName, Name: shadowName}}, true, materializedViewShadowObject, true)
}

// RefreshMaterializedViewCompleteOutOfPlaceCutover atomically swaps a built
// shadow table into the MV name and migrates refresh metadata.
func (e *executor) RefreshMaterializedViewCompleteOutOfPlaceCutover(
	ctx sessionctx.Context,
	schemaID int64,
	schemaName ast.CIStr,
	viewName ast.CIStr,
	oldMViewID int64,
	shadowTableID int64,
	buildReadTSO uint64,
	buildSources []model.MViewRefreshSource,
	expectedOldMViewRevision *uint64,
	expectedLastSuccessReadTSO uint64,
	expectedLastSuccessReadTSONull bool,
	nextRefreshUnixSeconds *int64,
	shouldUpdateNextRefreshUnixSeconds bool,
) error {
	is := e.infoCache.GetLatest()
	involvingSchemas, err := buildMViewRefreshOutOfPlaceCutoverInvolvingSchemaInfo(context.Background(), is, schemaName, oldMViewID, shadowTableID)
	if err != nil {
		return errors.Trace(err)
	}
	sessionVars := ctx.GetSessionVars() //nolint:forbidigo
	job := &model.Job{
		Version: model.GetJobVerInUse(), SchemaID: schemaID, TableID: oldMViewID,
		SchemaName: schemaName.L, TableName: viewName.L, Type: model.ActionMViewRefreshOutOfPlaceCutover,
		BinlogInfo: &model.HistoryInfo{}, InvolvingSchemaInfo: involvingSchemas,
		CDCWriteSource: sessionVars.CDCWriteSource, SQLMode: sessionVars.SQLMode,
	}
	oldMView, _ := is.TableByID(context.Background(), oldMViewID)
	var oldMLogID int64
	if base := oldMView.Meta().MaterializedViewBase; base != nil {
		oldMLogID = base.MLogID
	}
	args := &model.RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs{
		OldMLogID:  oldMLogID,
		OldMViewID: oldMViewID, ShadowTableID: shadowTableID, BuildReadTSO: buildReadTSO, BuildSources: buildSources,
		ExpectedOldMViewRevision: expectedOldMViewRevision, ExpectedLastSuccessReadTSO: expectedLastSuccessReadTSO,
		ExpectedLastSuccessReadTSONull: expectedLastSuccessReadTSONull, NextRefreshUnixSeconds: nextRefreshUnixSeconds,
		ShouldUpdateNextRefreshUnixSeconds: shouldUpdateNextRefreshUnixSeconds,
	}
	return errors.Trace(e.doDDLJob2(ctx, job, args))
}

func buildMViewRefreshOutOfPlaceCutoverInvolvingSchemaInfo(
	ctx context.Context,
	is infoschema.InfoSchema,
	schemaName ast.CIStr,
	oldMViewID int64,
	shadowTableID int64,
) ([]model.InvolvingSchemaInfo, error) {
	var involving []model.InvolvingSchemaInfo
	seen := make(map[int64]struct{})
	addTable := func(id int64) (*model.TableInfo, error) {
		tbl, ok := is.TableByID(ctx, id)
		if !ok {
			return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs(
				fmt.Sprintf("refresh materialized view complete OUT OF PLACE cutover: table %d not found", id),
			)
		}
		info := tbl.Meta()
		if _, ok := seen[id]; !ok {
			db, ok := infoschema.SchemaByTable(is, info)
			if !ok {
				return nil, infoschema.ErrDatabaseNotExists.GenWithStackByArgs(schemaName.O)
			}
			seen[id] = struct{}{}
			involving = append(involving, model.InvolvingSchemaInfo{
				Database: db.Name.L, Table: info.Name.L, Mode: model.ExclusiveInvolving,
			})
		}
		return info, nil
	}
	oldMView, err := addTable(oldMViewID)
	if err != nil {
		return nil, err
	}
	if oldMView.MaterializedView == nil {
		return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs(
			"refresh materialized view complete OUT OF PLACE cutover: old materialized view metadata missing",
		)
	}
	if err := checkTableModeIsNormal(oldMView); err != nil {
		return nil, err
	}
	var inputMLogIDs []int64
	for _, id := range oldMView.MaterializedView.BaseTableIDs {
		base, err := addTable(id)
		if err != nil {
			return nil, err
		}
		if base.MaterializedViewBase != nil && base.MaterializedViewBase.MLogID != 0 {
			inputMLogIDs = append(inputMLogIDs, base.MaterializedViewBase.MLogID)
		}
	}
	if _, err := addTable(shadowTableID); err != nil {
		return nil, err
	}
	for _, id := range inputMLogIDs {
		tbl, ok := is.TableByID(ctx, id)
		if !ok {
			return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs(
				fmt.Sprintf("refresh materialized view complete OUT OF PLACE cutover: table %d not found", id),
			)
		}
		// Cutover only rewrites source logs that list the old MV as a dependent.
		mlog := tbl.Meta().MaterializedViewLog
		if mlog == nil || !hasMaterializedViewID(mlog.DependentMViewIDs, oldMViewID) {
			continue
		}
		if _, err := addTable(id); err != nil {
			return nil, err
		}
	}
	if base := oldMView.MaterializedViewBase; base != nil {
		if base.MLogID != 0 {
			if _, err := addTable(base.MLogID); err != nil {
				return nil, err
			}
		}
		for _, id := range base.MViewIDs {
			if _, err := addTable(id); err != nil {
				return nil, err
			}
		}
	}
	return involving, nil
}

// validateMaterializedViewNestingDepth checks the longest source chain, counting
// the new MV as depth 1. The depth budget also bounds traversal of cyclic metadata.
func validateMaterializedViewNestingDepth(source *model.TableInfo, getTable func(int64) (*model.TableInfo, error)) error {
	// TODO: Limit the number of visited dependency nodes before supporting MVs
	// with multiple sources. The depth limit alone does not bound metadata reads
	// or the depth cache size.
	depths := make(map[int64]int)
	var sourceDepth func(*model.TableInfo, int) (int, error)
	sourceDepth = func(tbl *model.TableInfo, remainingDepth int) (int, error) {
		if tbl.MaterializedView == nil {
			return 0, nil
		}
		cachedDepth := depths[tbl.ID]
		if remainingDepth == 0 || cachedDepth > remainingDepth {
			return 0, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("materialized view nesting depth exceeds maximum of %d", maxMaterializedViewNestingDepth)
		}
		if cachedDepth > 0 {
			return cachedDepth, nil
		}
		depth := 1
		for _, baseTableID := range tbl.MaterializedView.BaseTableIDs {
			baseTable, err := getTable(baseTableID)
			if err != nil {
				return 0, errors.Trace(err)
			}
			baseDepth, err := sourceDepth(baseTable, remainingDepth-1)
			if err != nil {
				return 0, err
			}
			depth = max(depth, baseDepth+1)
		}
		depths[tbl.ID] = depth
		return depth, nil
	}
	_, err := sourceDepth(source, maxMaterializedViewNestingDepth-1)
	return err
}

// validateMaterializedViewSourceState validates the object that an MV definition
// reads. Public physical tables and ready MVs are valid sources; protected MV
// auxiliary tables and SQL views are not.
func validateMaterializedViewSourceState(schemaName string, source *model.TableInfo) error {
	if source == nil {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: source object is nil")
	}
	if source.IsView() ||
		source.IsSequence() ||
		source.TempTableType != model.TempTableNone ||
		source.MaterializedViewShadow != nil ||
		source.MaterializedViewLog != nil {
		return dbterror.ErrWrongObject.GenWithStackByArgs(schemaName, source.Name, "BASE TABLE")
	}
	if source.State != model.StatePublic {
		return dbterror.ErrInvalidDDLState.GenWithStack("source object %s is not in public, but %s", source.Name, source.State)
	}
	if source.GetPartitionInfo() != nil {
		return errUnsupportedMaterializedViewOnPartitionTable("CREATE MATERIALIZED VIEW")
	}
	if source.MaterializedView != nil && !source.MaterializedView.GetInitBuildState().IsReady() {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs(source.MaterializedView.GetInitBuildState().AccessErrorMessage(schemaName + "." + source.Name.O))
	}
	return nil
}

func validateMaterializedViewSourceMLog(schemaName string, source, mlog *model.TableInfo) error {
	if source == nil {
		return errors.Errorf("materialized view log does not exist for source object %s", schemaName)
	}
	if source.MaterializedViewBase == nil || source.MaterializedViewBase.MLogID == 0 {
		return errors.Errorf("materialized view log does not exist for source object %s.%s", schemaName, source.Name.O)
	}
	if mlog == nil ||
		mlog.ID != source.MaterializedViewBase.MLogID ||
		mlog.MaterializedViewLog == nil ||
		mlog.MaterializedViewLog.BaseTableID != source.ID {
		mlogName := ""
		if mlog != nil {
			mlogName = mlog.Name.O
		}
		return errors.Errorf("table %s is not a materialized view log for source object %s.%s", mlogName, schemaName, source.Name.O)
	}
	if mlog.State != model.StatePublic {
		return dbterror.ErrInvalidDDLState.GenWithStack("materialized view log %s is not in public, but %s", mlog.Name, mlog.State)
	}
	return nil
}
