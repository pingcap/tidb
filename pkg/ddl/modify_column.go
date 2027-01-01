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

package ddl

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl/bdr"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/ddl/notifier"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/metabuild"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	parser_types "github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/filter"
	"github.com/pingcap/tidb/pkg/util/generatedexpr"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"go.uber.org/zap"
)

func hasModifyFlag(col *model.ColumnInfo) bool {
	return col.ChangingFieldType != nil || mysql.HasPreventNullInsertFlag(col.GetFlag())
}

func isColumnCommentOnlyChange(oldCol, newCol *model.ColumnInfo) bool {
	if oldCol == nil || newCol == nil {
		return false
	}
	oldClone := oldCol.Clone()
	newClone := newCol.Clone()
	newClone.Comment = oldClone.Comment
	return reflect.DeepEqual(oldClone, newClone)
}

// clearModifyColumnTempFlags removes in-progress modify-column markers from col.
func clearModifyColumnTempFlags(col *model.ColumnInfo) {
	if !hasModifyFlag(col) {
		return
	}
	col.DelFlag(mysql.PreventNullInsertFlag)
	col.ChangingFieldType = nil
}

func getChangingCol(
	args *model.ModifyColumnArgs,
	tblInfo *model.TableInfo,
	oldCol *model.ColumnInfo,
) (*model.ColumnInfo, error) {
	changingCol := args.ChangingColumn
	if changingCol == nil {
		changingCol = args.Column.Clone()
		changingCol.Name = ast.NewCIStr(model.GenUniqueChangingColumnName(tblInfo, oldCol))
		changingCol.ChangeStateInfo = &model.ChangeStateInfo{DependencyColumnOffset: oldCol.Offset}
		InitAndAddColumnToTable(tblInfo, changingCol)

		var redundantIdxs []int64
		indexesToChange := FindRelatedIndexesToChange(tblInfo, oldCol.Name)
		for _, info := range indexesToChange {
			newIdxID := AllocateIndexID(tblInfo)
			if !info.isTemp {
				// We create a temp index for each normal index.
				tmpIdx := info.IndexInfo.Clone()
				tmpIdx.ID = newIdxID
				tmpIdx.Name = ast.NewCIStr(model.GenUniqueChangingIndexName(tblInfo, info.IndexInfo))
				UpdateIndexCol(tmpIdx.Columns[info.Offset], changingCol)
				tblInfo.Indices = append(tblInfo.Indices, tmpIdx)
			} else {
				// The index is a temp index created by previous modify column job(s).
				// We can overwrite it to reduce reorg cost, because it will be dropped eventually.
				tmpIdx := info.IndexInfo
				oldTempIdxID := tmpIdx.ID
				tmpIdx.ID = newIdxID
				UpdateIndexCol(tmpIdx.Columns[info.Offset], changingCol)
				redundantIdxs = append(redundantIdxs, oldTempIdxID)
			}
		}
		args.RedundantIdxs = redundantIdxs
		return changingCol, nil
	}

	changingCol = model.FindColumnInfoByID(tblInfo.Columns, args.ChangingColumn.ID)
	if changingCol == nil {
		logutil.DDLLogger().Error("the changing column has been removed")
		return nil, errors.Trace(infoschema.ErrColumnNotExists.GenWithStackByArgs(oldCol.Name, tblInfo.Name))
	}

	return changingCol, nil
}

func initializeChangingIndexes(
	args *model.ModifyColumnArgs,
	tblInfo *model.TableInfo,
	oldCol *model.ColumnInfo,
) error {
	if args.ChangingColumn != nil {
		return nil
	}

	if err := checkColumnAlreadyExists(tblInfo, args); err != nil {
		return errors.Trace(err)
	}

	tmpCol := oldCol.Clone()
	tmpCol.FieldType = args.Column.FieldType

	var redundantIdxs []int64
	indexesToChange := FindRelatedIndexesToChange(tblInfo, oldCol.Name)
	for _, info := range indexesToChange {
		newIdxID := AllocateIndexID(tblInfo)
		if !info.isTemp {
			// We create a temp index for each normal index.
			tmpIdx := info.IndexInfo.Clone()
			tmpIdx.State = model.StateNone
			tmpIdx.ID = newIdxID
			tmpIdx.Name = ast.NewCIStr(model.GenUniqueChangingIndexName(tblInfo, info.IndexInfo))
			tmpIdx.Columns[info.Offset].UseChangingType = true
			UpdateIndexCol(tmpIdx.Columns[info.Offset], tmpCol)
			tblInfo.Indices = append(tblInfo.Indices, tmpIdx)
		} else {
			// The index is a temp index created by previous modify column job(s).
			// We can just allocate a new ID, and gc the old one later.
			tmpIdx := info.IndexInfo
			tmpIdx.State = model.StateNone
			oldTempIdxID := tmpIdx.ID
			tmpIdx.ID = newIdxID
			tmpIdx.Columns[info.Offset].UseChangingType = true
			UpdateIndexCol(tmpIdx.Columns[info.Offset], tmpCol)
			redundantIdxs = append(redundantIdxs, oldTempIdxID)
		}
	}
	args.RedundantIdxs = redundantIdxs
	args.ChangingColumn = args.Column.Clone()
	return nil
}

func (w *worker) onModifyColumn(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetModifyColumnArgs(job)
	defer func() {
		failpoint.InjectCall("getModifyColumnType", args.ModifyColumnType)
	}()
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	dbInfo, tblInfo, oldCol, err := getModifyColumnInfo(jobCtx.metaMut, job, args)
	if err != nil {
		return ver, errors.Trace(err)
	}

	if args.ModifyColumnType == model.ModifyTypeRenameOnly {
		if oldCol.ID != args.Column.ID {
			job.State = model.JobStateCancelled
			return ver, dbterror.ErrColumnInChange.GenWithStackByArgs(oldCol.Name, args.Column.ID)
		}
		// Earlier jobs or subjobs may have changed the definition. Use the
		// current one for both validation and publication.
		newCol := oldCol.Clone()
		newCol.Name = args.Column.Name
		args.Column = newCol
	}

	// A partial index referencing oldCol may have been added after this job was submitted.
	// Check at StateNone before any reorg, flag mutation, allocator migration, or non-revertible mark.
	if job.SchemaState == model.StateNone && !job.IsRollingback() {
		if err = checkColumnReferencedByPartialCondition(tblInfo, oldCol.Name); err != nil {
			if args.ModifyColumnType != model.ModifyTypeRenameOnly && hasModifyFlag(oldCol) {
				job.State = model.JobStateRollingback
			} else {
				job.State = model.JobStateCancelled
			}
			return ver, errors.Trace(err)
		}
	}

	// The column found by name may not be the one checked when the job was submitted.
	if job.SchemaState == model.StateNone && !job.IsRollingback() {
		if err := checkGeometryModify(oldCol, args.Column); err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
	}

	// Check index prefix length for the first time
	if job.SchemaState == model.StateNone {
		columns := getReplacedColumns(tblInfo, oldCol, args.Column)
		typeChanged := !oldCol.FieldType.Equal(&args.Column.FieldType)
		allIdxs := buildRelatedIndexInfos(tblInfo, oldCol.ID)
		for _, idx := range allIdxs {
			if err := checkIndexInModifiableColumns(columns, idx, typeChanged); err != nil {
				job.State = model.JobStateCancelled
				return ver, errors.Trace(err)
			}
		}
	}

	// A masking policy may have been created on the column after this job was
	// submitted, so the submission-time check alone cannot protect its shape.
	// Jobs on the same table run serially: checking once before the first step
	// is enough.
	if job.SchemaState == model.StateNone && !job.IsRollingback() &&
		isMaskedColumnTypeOrCharsetChanged(oldCol, args.Column) {
		policy, err := w.getMaskingPolicyByTableColumnFromSysTable(jobCtx.stepCtx, tblInfo.ID, oldCol.ID)
		if err != nil {
			return ver, errors.Trace(err)
		}
		if policy != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("masked column type/length/precision/charset/collation change is forbidden"))
		}
	}

	// For first time running this job, or the job from older version,
	// validate and resolve ModifyColumnType from current metadata.
	resolvedModifyType := false
	if args.ModifyColumnType == model.ModifyTypeNone ||
		args.ModifyColumnType == model.ModifyColumnType(mysql.TypeNull) {
		var modifyType model.ModifyColumnType
		if args.ChangingColumn != nil {
			// Legacy jobs that already created a changing column/indexes on an
			// older binary must stay on the full-reorg state machine for both
			// resume and rollback cleanup.
			modifyType = model.ModifyTypeReorg
		} else {
			// Check the modify types again, as the type may be changed by other no-reorg modify-column jobs.
			// For example, there are two DDLs submitted in parallel:
			//      CREATE TABLE t (c VARCHAR(255) charset utf8);
			// 		ALTER TABLE t MODIFY COLUMN c VARCHAR(255) charset utf8mb4;
			// 		ALTER TABLE t MODIFY COLUMN c VARCHAR(100) charset utf8;
			// Previously, the second DDL will be submitted successfully (VARCHAR(255) utf8 -> VARCHAR(100) utf8 is OK)
			// but fail during execution, since the columnID has changed. However, as we now may reuse the old column,
			// we must check the type again here as utf8mb4->utf8 is an invalid change.
			var resolveErr error
			modifyType, resolveErr = resolveModifyColumnType(tblInfo, oldCol, args.Column, args.ModifyColumnType, job.SQLMode)
			if resolveErr != nil {
				job.State = model.JobStateCancelled
				return ver, errors.Trace(resolveErr)
			}
		}

		args.ModifyColumnType = modifyType
		resolvedModifyType = true
		logutil.DDLLogger().Info("get type for modify column",
			zap.String("query", job.Query),
			zap.String("oldColumnName", args.OldColumnName.L),
			zap.Int64("oldColumnID", oldCol.ID),
			zap.String("type", model.ModifyTypeToString(args.ModifyColumnType)),
		)
	}

	if job.IsRollingback() {
		switch args.ModifyColumnType {
		case model.ModifyTypeRenameOnly:
			job.FinishTableJob(model.JobStateRollbackDone, model.StateNone, ver, tblInfo)
			job.FillFinishedArgs(&model.ModifyColumnArgs{})
			return ver, nil
		case model.ModifyTypePrecheck, model.ModifyTypeNoReorg, model.ModifyTypeNoReorgWithCheck:
			// For those column-type-change jobs which don't need reorg, or checking.
			return rollbackModifyColumnJob(jobCtx, tblInfo, job, args.Column, oldCol)
		case model.ModifyTypeReorg:
			// For those column-type-change jobs which need reorg.
			return rollbackModifyColumnJobWithReorg(jobCtx, tblInfo, job, oldCol, args)
		case model.ModifyTypeIndexReorg:
			// For those column-type-change jobs which reorg the index only.
			return rollbackModifyColumnJobWithIndexReorg(jobCtx, tblInfo, job, oldCol, args)
		}
	}

	// A generated column or functional index may have been added since submission.
	// Reorg paths check this dependency in isGeneratedRelatedColumn below.
	switch args.ModifyColumnType {
	case model.ModifyTypePrecheck, model.ModifyTypeNoReorg, model.ModifyTypeNoReorgWithCheck:
		if ok, _, hidden := hasDependentByGeneratedColumn(tblInfo, oldCol.Name); ok {
			if hasModifyFlag(oldCol) {
				job.State = model.JobStateRollingback
			} else {
				job.State = model.JobStateCancelled
			}
			err := generatedColumnDependencyError(oldCol.Name, hidden)
			if oldCol.Name.L == args.Column.Name.L {
				return ver, dbterror.ErrUnsupportedOnGeneratedColumn.GenWithStackByArgs(err.Error())
			}
			return ver, err
		}
	}

	// Reject invalid positions before migrating the allocator used by the
	// unchanged AUTO_INCREMENT table.
	if args.NewShardBits != 0 {
		if err = validatePosition(tblInfo, oldCol, args.Position); err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
	}

	// Do some checks for all modify column types.
	err = checkAndApplyAutoRandomBits(jobCtx, dbInfo, tblInfo, oldCol, args.Column, args.NewShardBits)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	noReorg := args.ModifyColumnType == model.ModifyTypeRenameOnly ||
		args.ModifyColumnType == model.ModifyTypeNoReorg ||
		args.ModifyColumnType == model.ModifyTypeNoReorgWithCheck
	if !resolvedModifyType {
		change, err := analyzeModifyColumn(tblInfo, oldCol, args.Column)
		if err == nil && noReorg && !canResumeWithoutReorg(oldCol, args.ModifyColumnType, change) {
			err = dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs(
				"the saved plan cannot safely reuse existing rows, please retry the DDL")
		}
		if err != nil {
			if noReorg && args.ModifyColumnType != model.ModifyTypeRenameOnly && hasModifyFlag(oldCol) {
				job.State = model.JobStateRollingback
			} else {
				job.State = model.JobStateCancelled
			}
			return ver, errors.Trace(err)
		}
	}

	if args.ChangingColumn == nil {
		if err := checkColumnAlreadyExists(tblInfo, args); err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
	}

	if tblInfo.MaterializedViewBase != nil && job.MultiSchemaInfo != nil && job.MultiSchemaInfo.Revertible && noReorg {
		// Reject unsupported descendant changes before this sub-job's last reversible
		// point. Applying the change rechecks dependencies, which can grow outside
		// the submitted involving set between job steps.
		if _, err := buildMaterializedViewRelatedTableInfoForModifyColumn(
			jobCtx.stepCtx, w.sess.Context, jobCtx.infoCache.GetLatest(), jobCtx.metaMut, "MODIFY COLUMN", tblInfo, oldCol, args.Column,
		); err != nil {
			if args.ModifyColumnType == model.ModifyTypeRenameOnly {
				job.State = model.JobStateCancelled
			} else {
				job.State = model.JobStateRollingback
			}
			return ver, errors.Trace(err)
		}
	}

	switch args.ModifyColumnType {
	case model.ModifyTypePrecheck:
		return w.precheckForVarcharToChar(jobCtx, job, args, dbInfo, tblInfo, oldCol)
	case model.ModifyTypeNoReorgWithCheck:
		return w.doModifyColumnWithCheck(jobCtx, job, dbInfo, tblInfo, args.Column, oldCol, args.Position)
	case model.ModifyTypeRenameOnly, model.ModifyTypeNoReorg:
		return w.doModifyColumnNoCheck(jobCtx, job, tblInfo, args.Column, oldCol, args.Position)
	}

	// Checks for ModifyTypeReorg and ModifyTypeIndexReorg.
	if err = isGeneratedRelatedColumn(tblInfo, args.Column, oldCol); err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	if isColumnarIndexColumn(tblInfo, oldCol) {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("columnar indexes on the column"))
	}
	if mysql.HasPriKeyFlag(oldCol.GetFlag()) {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("can't modify column in primary key")
	}

	if job.SchemaState == model.StateNone {
		err = reCheckPartitionModifiableColumn(w, tblInfo, oldCol, args.Column)
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, err
		}
	}

	defer checkTableInfo(tblInfo)

	if args.ModifyColumnType == model.ModifyTypeIndexReorg {
		if err := initializeChangingIndexes(args, tblInfo, oldCol); err != nil {
			return ver, errors.Trace(err)
		}
		return w.doModifyColumnIndexReorg(
			jobCtx, job, dbInfo, tblInfo, oldCol, args)
	}

	changingCol, err := getChangingCol(args, tblInfo, oldCol)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	return w.doModifyColumnTypeWithData(
		jobCtx, job, dbInfo, tblInfo, changingCol, oldCol, args)
}

func checkColumnAlreadyExists(tblInfo *model.TableInfo, args *model.ModifyColumnArgs) error {
	// If we want to rename the column name, we need to check whether it already exists.
	if args.Column.Name.L != args.OldColumnName.L {
		c := model.FindColumnInfo(tblInfo.Columns, args.Column.Name.L)
		if c != nil {
			return errors.Trace(infoschema.ErrColumnExists.GenWithStackByArgs(args.Column.Name))
		}
	}
	return nil
}

// rollbackModifyColumnJob rollbacks the job who doesn't need to reorg the data.
func rollbackModifyColumnJob(
	jobCtx *jobContext, tblInfo *model.TableInfo, job *model.Job,
	newCol, oldCol *model.ColumnInfo) (ver int64, err error) {
	if oldCol.ID == newCol.ID {
		clearModifyColumnTempFlags(tblInfo.Columns[oldCol.Offset])
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
	}
	job.FinishTableJob(model.JobStateRollbackDone, model.StateNone, ver, tblInfo)
	// For those column changes which doesn't need reorg data, we should also mock empty args for delete range.
	job.FillFinishedArgs(&model.ModifyColumnArgs{})
	return ver, nil
}

// rollbackModifyColumnJobWithReorg is used to rollback modify-column job which need to
// reorg both the row and index data.
func rollbackModifyColumnJobWithReorg(
	jobCtx *jobContext, tblInfo *model.TableInfo, job *model.Job,
	oldCol *model.ColumnInfo, args *model.ModifyColumnArgs) (ver int64, err error) {
	clearModifyColumnTempFlags(tblInfo.Columns[oldCol.Offset])

	var changingIdxIDs []int64
	if args.ChangingColumn != nil {
		changingIdxIDs = getRelatedIndexIDs(tblInfo, args.ChangingColumn.ID, job.ReorgMeta.ReorgTp.NeedMergeProcess())
		// The job is in the middle state. The appended changingCol and changingIndex should
		// be removed from the tableInfo as well.
		removeChangingColAndIdxs(tblInfo, args.ChangingColumn.ID)
	}
	ver, err = updateVersionAndTableInfoWithCheck(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateRollbackDone, model.StateNone, ver, tblInfo)
	args.IndexIDs = changingIdxIDs
	args.PartitionIDs = getPartitionIDs(tblInfo)
	job.FillFinishedArgs(args)
	return ver, nil
}

// rollbackModifyColumnJobWithIndexReorg is used to rollback modify-column job which
// only need to reorg the index.
func rollbackModifyColumnJobWithIndexReorg(
	jobCtx *jobContext, tblInfo *model.TableInfo, job *model.Job,
	oldCol *model.ColumnInfo, args *model.ModifyColumnArgs) (ver int64, err error) {
	clearModifyColumnTempFlags(tblInfo.Columns[oldCol.Offset])

	allIdxs := buildRelatedIndexInfos(tblInfo, oldCol.ID)
	changingIdxInfos := make([]*model.IndexInfo, 0, len(allIdxs)/2)
	for _, idx := range allIdxs {
		for _, idxCol := range idx.Columns {
			if idxCol.Name.L == oldCol.Name.L && idxCol.UseChangingType {
				changingIdxInfos = append(changingIdxInfos, idx)
				break
			}
		}
	}
	for _, idx := range changingIdxInfos {
		args.IndexIDs = append(args.IndexIDs, idx.ID)
	}
	args.IndexIDs = append(args.IndexIDs, getIngestTempIndexIDs(job, changingIdxInfos)...)
	removeOldIndexes(tblInfo, changingIdxInfos)

	ver, err = updateVersionAndTableInfoWithCheck(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateRollbackDone, model.StateNone, ver, tblInfo)
	args.PartitionIDs = getPartitionIDs(tblInfo)
	job.FillFinishedArgs(args)
	return ver, nil
}

func getModifyColumnInfo(
	t *meta.Mutator, job *model.Job, args *model.ModifyColumnArgs,
) (*model.DBInfo, *model.TableInfo, *model.ColumnInfo, error) {
	dbInfo, err := checkSchemaExistAndCancelNotExistJob(t, job)
	if err != nil {
		return nil, nil, nil, errors.Trace(err)
	}

	tblInfo, err := GetTableInfoAndCancelFaultJob(t, job, job.SchemaID)
	if err != nil {
		return nil, nil, nil, errors.Trace(err)
	}

	var oldCol *model.ColumnInfo
	// Use column ID to locate the old column.
	// It is persisted to job arguments after the first execution.
	if args.OldColumnID > 0 {
		oldCol = model.FindColumnInfoByID(tblInfo.Columns, args.OldColumnID)
	} else {
		// Lower version TiDB doesn't persist the old column ID to job arguments.
		// We have to use the old column name to locate the old column.
		oldCol = model.FindColumnInfo(tblInfo.Columns, model.GenRemovingObjName(args.OldColumnName.L))
		if oldCol == nil {
			// The old column maybe not in removing state.
			oldCol = model.FindColumnInfo(tblInfo.Columns, args.OldColumnName.L)
		}
		if oldCol != nil {
			args.OldColumnID = oldCol.ID
			logutil.DDLLogger().Info("run modify column job, find old column by name",
				zap.Int64("jobID", job.ID),
				zap.String("oldColumnName", args.OldColumnName.L),
				zap.Int64("oldColumnID", oldCol.ID),
			)
		}
	}
	if oldCol == nil {
		job.State = model.JobStateCancelled
		return nil, nil, nil, errors.Trace(infoschema.ErrColumnNotExists.GenWithStackByArgs(args.OldColumnName, tblInfo.Name))
	}
	return dbInfo, tblInfo, oldCol, errors.Trace(err)
}

func (w *worker) finishModifyColumnWithoutReorg(
	jobCtx *jobContext,
	job *model.Job,
	tblInfo *model.TableInfo,
	newCol, oldCol *model.ColumnInfo,
	pos *ast.ColumnPosition,
) (ver int64, _ error) {
	if err := adjustTableInfoAfterModifyColumn(tblInfo, newCol, oldCol, pos); err != nil {
		job.State = model.JobStateRollingback
		return ver, errors.Trace(err)
	}
	if err := w.syncMaskingPolicyForModifiedColumn(jobCtx, tblInfo, oldCol, newCol); err != nil {
		job.State = model.JobStateRollingback
		return ver, errors.Trace(err)
	}

	childTableInfos, err := adjustForeignKeyChildTableInfoAfterModifyColumn(jobCtx.infoCache, jobCtx.metaMut, job, tblInfo, newCol, oldCol)
	if err != nil {
		return ver, errors.Trace(err)
	}
	mvRelatedInfos, err := buildMaterializedViewRelatedTableInfoForModifyColumn(
		jobCtx.stepCtx, w.sess.Context, jobCtx.infoCache.GetLatest(), jobCtx.metaMut, "MODIFY COLUMN", tblInfo, oldCol, newCol,
	)
	if err != nil {
		job.State = model.JobStateRollingback
		return ver, errors.Trace(err)
	}
	multiInfos := append(childTableInfos, mvRelatedInfos...)
	ver, err = updateVersionAndTableInfoWithCheck(jobCtx, job, tblInfo, true, multiInfos...)
	if err != nil {
		// Modified the type definition of 'null' to 'not null' before this, so rollBack the job when an error occurs.
		job.State = model.JobStateRollingback
		return ver, errors.Trace(err)
	}

	finishTableJobWithMViewChanges(job, model.StatePublic, ver, tblInfo, mvRelatedInfos)
	// For those column-type-change type which doesn't need reorg data, we should also mock the job args for delete range.
	job.FillFinishedArgs(&model.ModifyColumnArgs{})
	return ver, nil
}

// MODIFY COLUMN sub-jobs share the parent's BinlogInfo. Keep the latest version
// of each changed MV or log, including tables changed only by an earlier sub-job.
func finishTableJobWithMViewChanges(
	job *model.Job, state model.SchemaState, ver int64, base *model.TableInfo, changed []schemaIDAndTableInfo,
) {
	infos := job.BinlogInfo.MultipleTableInfos
	if len(infos) == 0 && len(changed) == 0 {
		job.FinishTableJob(model.JobStateDone, state, ver, base)
		return
	}

	// FinishMultipleTableJob uses the last entry as the primary TableInfo.
	// Refresh it even when a later sub-job changes only the base table.
	if n := len(infos); n == 0 {
		infos = make([]*model.TableInfo, 0, len(changed)+1)
	} else if infos[n-1].ID == job.TableID {
		infos = infos[:n-1]
	}
	if len(changed) > 0 {
		positions := make(map[int64]int, len(infos))
		for i, info := range infos {
			positions[info.ID] = i
		}
		for _, info := range changed {
			if i, ok := positions[info.tblInfo.ID]; ok {
				infos[i] = info.tblInfo
			} else {
				infos = append(infos, info.tblInfo)
			}
		}
	}
	job.FinishMultipleTableJob(model.JobStateDone, state, ver, append(infos, base))
}

type mvColumnChange struct {
	oldCol *model.ColumnInfo
	newCol *model.ColumnInfo
}

func (change *mvColumnChange) sameTypeIgnoring(flags uint) bool {
	oldType, newType := change.oldCol.FieldType, change.newCol.FieldType
	oldType.DelFlag(flags)
	newType.DelFlag(flags)
	return oldType.Equals(&newType)
}

func (change *mvColumnChange) nullabilityChanged() bool {
	return mysql.HasNotNullFlag(change.oldCol.GetFlag()) != mysql.HasNotNullFlag(change.newCol.GetFlag())
}

func buildMaterializedViewRelatedTableInfoForModifyColumn(
	ctx context.Context,
	sctx sessionctx.Context,
	is infoschema.InfoSchema,
	metaMut *meta.Mutator,
	op string,
	baseTblInfo *model.TableInfo,
	oldCol *model.ColumnInfo,
	newCol *model.ColumnInfo,
) ([]schemaIDAndTableInfo, error) {
	if baseTblInfo.MaterializedViewBase == nil || isColumnCommentOnlyChange(oldCol, newCol) {
		return nil, nil
	}

	var relatedInfos []schemaIDAndTableInfo
	// Keep one pending TableInfo per table so all column changes are persisted together.
	relatedIndexes := make(map[int64]int)
	loadTable := func(tableID int64, description string) (schemaIDAndTableInfo, error) {
		if index, ok := relatedIndexes[tableID]; ok {
			return relatedInfos[index], nil
		}
		infoFromIS, ok := is.TableInfoByID(tableID)
		if !ok {
			return schemaIDAndTableInfo{}, dbterror.ErrInvalidDDLJob.GenWithStack("modify column: %s table not found", description)
		}
		db, ok := infoschema.SchemaByTable(is, infoFromIS)
		if !ok {
			return schemaIDAndTableInfo{}, dbterror.ErrInvalidDDLJob.GenWithStack("modify column: %s schema not found", description)
		}
		var info *model.TableInfo
		if metaMut == nil {
			// Preflight must not mutate shared InfoSchema metadata.
			info = infoFromIS.Clone()
		} else {
			var err error
			info, err = getTableInfo(metaMut, tableID, db.ID)
			if err != nil {
				return schemaIDAndTableInfo{}, errors.Trace(err)
			}
		}
		return schemaIDAndTableInfo{schemaID: db.ID, tblInfo: info}, nil
	}
	addChangedTable := func(info schemaIDAndTableInfo) {
		if _, ok := relatedIndexes[info.tblInfo.ID]; !ok {
			relatedIndexes[info.tblInfo.ID] = len(relatedInfos)
			relatedInfos = append(relatedInfos, info)
		}
	}

	var visit func(*model.TableInfo, []mvColumnChange) error
	visit = func(base *model.TableInfo, changes []mvColumnChange) error {
		baseInfo := base.MaterializedViewBase
		if baseInfo == nil {
			return nil
		}
		var mlogColumns []ast.CIStr
		if baseInfo.MLogID != 0 {
			mlogInfo, err := loadTable(baseInfo.MLogID, "materialized view log")
			if err != nil {
				return err
			}
			if err := validateMaterializedViewLogInfoForModifyColumn(base, mlogInfo.tblInfo); err != nil {
				return err
			}
			mlogColumns = mlogInfo.tblInfo.MaterializedViewLog.Columns
			for _, change := range changes {
				oldCol, newCol := change.oldCol, change.newCol
				mlogCol, tracked, err := trackedMaterializedViewLogColumnForModifyColumn(mlogInfo.tblInfo, oldCol.Name.L)
				if err != nil {
					return err
				}
				if !tracked {
					continue
				}
				if err := checkMaterializedViewLogColumnSupportedForOp(op+" on base table with materialized view log", newCol); err != nil {
					return err
				}
				if isNullToNotNullChange(oldCol, newCol) {
					return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("%s on base table with materialized view log does not support changing tracked columns from NULL to NOT NULL", op)
				}
				newFieldType, err := validateMaterializedViewLogColumnTypeForModifyColumn(op, mlogInfo.tblInfo, mlogCol, newCol)
				if err != nil {
					return err
				}
				if !mlogCol.FieldType.Equals(&newFieldType) {
					mlogCol.FieldType = newFieldType
					addChangedTable(mlogInfo)
				}
			}
		} else if len(baseInfo.MViewIDs) != 0 {
			return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("modify column: base table has no materialized view log")
		}

		if len(baseInfo.MViewIDs) == 0 {
			return nil
		}
		changesByName := make(map[string]*mvColumnChange, len(changes))
		for i := range changes {
			changesByName[changes[i].oldCol.Name.L] = &changes[i]
		}
		for _, mviewID := range baseInfo.MViewIDs {
			mviewInfo, err := loadTable(mviewID, "dependent materialized view")
			if err != nil {
				return err
			}
			outputChanges, err := updateDependentMaterializedViewColumns(ctx, sctx, is, op, base, mlogColumns, mviewInfo.tblInfo, changesByName)
			if err != nil {
				return errors.Trace(err)
			}
			if len(outputChanges) == 0 {
				continue
			}
			addChangedTable(mviewInfo)
			if err := visit(mviewInfo.tblInfo, outputChanges); err != nil {
				return err
			}
		}
		return nil
	}
	candidate := baseTblInfo.Clone()
	for _, col := range candidate.Columns {
		if col.ID == oldCol.ID {
			col.FieldType = newCol.FieldType
			break
		}
	}
	if err := visit(candidate, []mvColumnChange{{oldCol: oldCol, newCol: newCol}}); err != nil {
		return nil, err
	}
	return relatedInfos, nil
}

func validateMaterializedViewLogInfoForModifyColumn(baseTblInfo, mlogTableInfo *model.TableInfo) error {
	if mlogTableInfo == nil || mlogTableInfo.MaterializedViewLog == nil || mlogTableInfo.MaterializedViewLog.BaseTableID != baseTblInfo.ID {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("modify column: invalid materialized view log metadata")
	}
	return nil
}

func trackedMaterializedViewLogColumnForModifyColumn(mlogTableInfo *model.TableInfo, colNameL string) (*model.ColumnInfo, bool, error) {
	for _, c := range mlogTableInfo.MaterializedViewLog.Columns {
		if c.L == colNameL {
			mlogCol := model.FindColumnInfo(mlogTableInfo.Columns, colNameL)
			if mlogCol == nil {
				return nil, true, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("modify column: materialized view log column not found")
			}
			return mlogCol, true, nil
		}
	}
	return nil, false, nil
}

func validateMaterializedViewLogColumnTypeForModifyColumn(
	op string,
	mlogTableInfo *model.TableInfo,
	mlogCol *model.ColumnInfo,
	newCol *model.ColumnInfo,
) (parser_types.FieldType, error) {
	newFieldType := fieldTypeForMVRelatedColumn(mlogCol, newCol)
	mlogNewCol := mlogCol.Clone()
	mlogNewCol.FieldType = newFieldType
	if !isMetaOnlyChange(mlogTableInfo, mlogCol, mlogNewCol) {
		return newFieldType, dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(
			fmt.Sprintf("%s on base table with materialized view log only supports no-reorg compatible type changes", op),
		)
	}
	return newFieldType, nil
}

func updateDependentMaterializedViewColumns(
	ctx context.Context,
	sctx sessionctx.Context,
	is infoschema.InfoSchema,
	op string,
	base *model.TableInfo,
	mlogColumns []ast.CIStr,
	mview *model.TableInfo,
	changes map[string]*mvColumnChange,
) ([]mvColumnChange, error) {
	if mview == nil || mview.MaterializedView == nil || len(mview.MaterializedView.SQLContent) == 0 {
		return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("modify column: invalid materialized view metadata")
	}
	if len(mview.MaterializedView.BaseTableIDs) != 1 || mview.MaterializedView.BaseTableIDs[0] != base.ID {
		return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("modify column: dependent materialized view base table mismatch")
	}
	sel, err := parseSelectFromSQL(mview.MaterializedView.SQLContent, mview.MaterializedView.DefinitionSQLMode)
	if err != nil {
		return nil, errors.Trace(err)
	}
	checker := mvExprChangeChecker{changes: changes, op: op, viewName: mview.Name.O}
	if err := checker.checkSelect(sel); err != nil {
		return nil, err
	}
	if !checker.affected {
		return nil, nil
	}

	db, ok := infoschema.SchemaByTable(is, base)
	if !ok {
		return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("modify column: base table schema not found")
	}
	restore, err := initMViewDefinitionSession(sctx, mview.MaterializedView, db.Name.L)
	if err != nil {
		return nil, err
	}
	defer restore()
	baseName := &ast.TableName{Schema: db.Name, Name: base.Name}
	if err := checker.checkPredicate(sctx, baseName, base, sel); err != nil {
		return nil, err
	}
	if _, err := validateCreateMaterializedViewQuery(sctx, baseName, base, mlogColumns, sel); err != nil {
		return nil, errors.Annotatef(err, "%s makes materialized view %s invalid", op, mview.Name.O)
	}
	if InferMaterializedViewSchema == nil {
		return nil, errors.New("materialized view schema inference is not initialized")
	}
	resultTypes, err := InferMaterializedViewSchema(ctx, sctx, is, sel, base)
	if err != nil {
		return nil, err
	}
	if len(resultTypes) != len(mview.Columns) {
		return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("modify column: materialized view output schema mismatch")
	}
	buildCtx := NewMetaBuildContextWithSctx(sctx)
	outputChanges := make([]mvColumnChange, 0, len(resultTypes))
	for offset, fieldType := range resultTypes {
		oldCol := mview.Columns[offset]
		// Apply the same column rules as CREATE MATERIALIZED VIEW, including
		// TEXT length adjustment and defaults, but keep the MV's current indexes.
		def := materializedViewOutputColumnDef(oldCol.Name, fieldType)
		col, _, err := buildColumnAndConstraint(buildCtx, offset, def, nil, mview.Charset, mview.Collate)
		if err != nil {
			return nil, errors.Trace(err)
		}
		newType := col.FieldType
		newType.AddFlag(oldCol.GetFlag() & mviewColumnKeyFlags)
		if oldCol.FieldType.Equals(&newType) {
			continue
		}
		newCol := oldCol.Clone()
		newCol.FieldType = newType
		mview.Columns[offset] = newCol
		outputChanges = append(outputChanges, mvColumnChange{oldCol: oldCol, newCol: newCol})
	}
	for _, change := range outputChanges {
		if !isMetaOnlyChange(mview, change.oldCol, change.newCol) || isNullToNotNullChange(change.oldCol, change.newCol) {
			return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("%s on base table with materialized view dependencies only supports no-reorg compatible type changes for materialized view result columns", op)
		}
		if err := checkColumnWithIndexConstraint(mview, change.oldCol, change.newCol); err != nil {
			return nil, err
		}
	}
	return outputChanges, nil
}

func initMViewDefinitionSession(sctx sessionctx.Context, info *model.MaterializedViewInfo, dbName string) (func(), error) {
	timezone := info.DefinitionTimeZone.Clone()
	loc, err := timezone.GetLocation()
	if err != nil {
		return nil, errors.Annotate(err, "modify column: invalid materialized view definition timezone")
	}
	vars := sctx.GetSessionVars() //nolint:forbidigo // The definition environment is saved and restored below.
	oldSQLMode, oldDivPrecisionIncrement := vars.SQLMode, vars.DivPrecisionIncrement
	oldTimeZone, oldDB := vars.TimeZone, vars.CurrentDB
	oldTypeFlags, oldErrLevels, oldStmtTimeZone := vars.StmtCtx.TypeFlags(), vars.StmtCtx.ErrLevels(), vars.StmtCtx.TimeZone()
	vars.SQLMode = info.DefinitionSQLMode
	vars.DivPrecisionIncrement = info.DefinitionDivPrecisionIncrement
	vars.TimeZone, vars.CurrentDB = loc, dbName
	vars.StmtCtx.SetTypeFlags(reorgTypeFlagsWithSQLMode(vars.SQLMode))
	vars.StmtCtx.SetErrLevels(reorgErrLevelsWithSQLMode(vars.SQLMode))
	vars.StmtCtx.SetTimeZone(loc)
	return func() {
		vars.SQLMode, vars.DivPrecisionIncrement = oldSQLMode, oldDivPrecisionIncrement
		vars.TimeZone, vars.CurrentDB = oldTimeZone, oldDB
		vars.StmtCtx.SetTypeFlags(oldTypeFlags)
		vars.StmtCtx.SetErrLevels(oldErrLevels)
		if oldStmtTimeZone != nil {
			vars.StmtCtx.SetTimeZone(oldStmtTimeZone)
		} else {
			vars.StmtCtx.SetTimeZone(vars.Location())
		}
	}, nil
}

func fieldTypeForMVRelatedColumn(oldRelatedCol *model.ColumnInfo, baseNewCol *model.ColumnInfo) parser_types.FieldType {
	newFieldType := baseNewCol.FieldType
	newFieldType.DelFlag(mviewSourceColumnFlags)
	newFieldType.AddFlag(oldRelatedCol.GetFlag() & mviewColumnKeyFlags)
	return newFieldType
}

func parseSelectFromSQL(sql string, sqlMode mysql.SQLMode) (*ast.SelectStmt, error) {
	p := parser.New()
	p.SetSQLMode(sqlMode)
	stmts, _, err := p.ParseSQL(sql)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if len(stmts) != 1 {
		return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("modify column: invalid materialized view select sql")
	}
	sel, ok := stmts[0].(*ast.SelectStmt)
	if !ok {
		return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("modify column: materialized view definition is not a SELECT statement")
	}
	return sel, nil
}

// Record dependencies before expression rewriting can fold them away.
// Only affected WHERE clauses need scalar compatibility checks.
type mvExprChangeChecker struct {
	changes      map[string]*mvColumnChange
	op           string
	viewName     string
	affected     bool
	whereColumns []string
}

func (c *mvExprChangeChecker) checkSelect(sel *ast.SelectStmt) error {
	// Direct SELECT columns are group keys even when GROUP BY uses an alias or ordinal.
	for _, field := range sel.Fields.Fields {
		if agg, ok := field.Expr.(*ast.AggregateFuncExpr); ok {
			for _, arg := range agg.Args {
				if err := c.checkValue(arg, false); err != nil {
					return err
				}
			}
			continue
		}
		if err := c.checkValue(field.Expr, true); err != nil {
			return err
		}
	}
	if sel.GroupBy != nil {
		for _, item := range sel.GroupBy.Items {
			if err := c.checkValue(item.Expr, true); err != nil {
				return err
			}
		}
	}
	if sel.Where != nil {
		for _, name := range collectColumnNamesInExpr(sel.Where) {
			change, err := c.checkColumn(name, false)
			if err != nil {
				return err
			}
			if change != nil && !slices.Contains(c.whereColumns, change.oldCol.Name.O) {
				c.whereColumns = append(c.whereColumns, change.oldCol.Name.O)
			}
		}
	}
	return nil
}

// CREATE permits only direct group keys and column or constant aggregate
// inputs. Fail closed if a more complex input depends on a changed column.
func (c *mvExprChangeChecker) checkValue(expr ast.ExprNode, groupKey bool) error {
	switch e := unwrapParentheses(expr).(type) {
	case nil, ast.ValueExpr:
		return nil
	case *ast.ColumnNameExpr:
		_, err := c.checkColumn(e.Name, groupKey)
		return err
	}
	for _, name := range collectColumnNamesInExpr(expr) {
		change, err := c.checkColumn(name, false)
		if err != nil {
			return err
		}
		if change != nil {
			return c.unsupportedChange(change.oldCol.Name.O)
		}
	}
	return nil
}

// checkColumn records the dependency and returns a change only if scalar
// expressions using the column need to be checked.
func (c *mvExprChangeChecker) checkColumn(name *ast.ColumnName, groupKey bool) (*mvColumnChange, error) {
	change := c.changes[name.Name.L]
	if change == nil {
		return nil, nil
	}
	c.affected = true
	oldCol, newCol := change.oldCol, change.newCol
	comparisonChanged := oldCol.GetCharset() != newCol.GetCharset() || oldCol.GetCollate() != newCol.GetCollate()
	if groupKey && (comparisonChanged || change.nullabilityChanged()) {
		return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("%s on base table with materialized view dependencies does not support changing charset/collation/nullability of group keys", c.op)
	}
	if comparisonChanged {
		return nil, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("%s on base table with materialized view dependencies does not support changing charset/collation of referenced columns", c.op)
	}
	// MV definitions cannot reference DEFAULT(column), so changing a default
	// does not affect expressions evaluated on existing rows.
	sameType := change.sameTypeIgnoring(mysql.NoDefaultValueFlag)
	// A virtual column is recomputed on read. Even with the same expression,
	// widening its type can expose values that were truncated in the MV.
	if (oldCol.IsVirtualGenerated() || newCol.IsVirtualGenerated()) &&
		(!sameType || oldCol.GeneratedExprString != newCol.GeneratedExprString) {
		return nil, c.unsupportedChange(change.oldCol.Name.O)
	}
	if sameType {
		return nil, nil
	}
	return change, nil
}

func (c *mvExprChangeChecker) checkPredicate(
	sctx sessionctx.Context, baseName *ast.TableName, base *model.TableInfo, sel *ast.SelectStmt,
) error {
	if len(c.whereColumns) == 0 {
		return nil
	}
	_, alias, err := extractSingleTableNameAndAliasFromSelect(sel)
	if err != nil {
		return err
	}
	// The candidate may itself be a modified parent MV. Restore all old
	// column types together rather than looking up a published table.
	before := base.Clone()
	for _, col := range before.Columns {
		if change := c.changes[col.Name.L]; change != nil {
			col.FieldType = change.oldCol.FieldType
		}
	}
	// Preserve dependencies such as IS NULL on a previously NOT NULL column.
	ctx := sctx.GetExprCtx()
	oldExpr, err := expression.BuildSimpleExpr(ctx, sel.Where, mviewExprInput(ctx, baseName, alias, before), expression.WithDisableConstantFolding())
	if err != nil {
		return err
	}
	newExpr, err := expression.BuildSimpleExpr(ctx, sel.Where, mviewExprInput(ctx, baseName, alias, base), expression.WithDisableConstantFolding())
	if err != nil {
		return err
	}
	if !expression.IsPredicateCompatible(oldExpr, newExpr) {
		return c.unsupportedChange(strings.Join(c.whereColumns, ", "))
	}
	return nil
}

func (c *mvExprChangeChecker) unsupportedChange(column string) error {
	return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("%s on column %s may change the result of a materialized view expression in %s", c.op, column, c.viewName)
}

// doModifyColumnNoCheck updates the column information and reorders all columns. It does not support modifying column data.
func (w *worker) doModifyColumnNoCheck(
	jobCtx *jobContext,
	job *model.Job,
	tblInfo *model.TableInfo,
	newCol, oldCol *model.ColumnInfo,
	pos *ast.ColumnPosition,
) (ver int64, _ error) {
	if oldCol.ID != newCol.ID {
		job.State = model.JobStateRollingback
		return ver, dbterror.ErrColumnInChange.GenWithStackByArgs(oldCol.Name, newCol.ID)
	}

	if job.MultiSchemaInfo != nil && job.MultiSchemaInfo.Revertible {
		job.MarkNonRevertible()
		// Store the mark and enter the next DDL handling loop.
		return updateVersionAndTableInfoWithCheck(jobCtx, job, tblInfo, false)
	}

	return w.finishModifyColumnWithoutReorg(jobCtx, job, tblInfo, newCol, oldCol, pos)
}

// precheckForVarcharToChar updates the column information and reorders all columns with data check.
func (w *worker) precheckForVarcharToChar(
	jobCtx *jobContext,
	job *model.Job,
	args *model.ModifyColumnArgs,
	dbInfo *model.DBInfo,
	tblInfo *model.TableInfo,
	oldCol *model.ColumnInfo,
) (ver int64, _ error) {
	newCol := args.Column
	if oldCol.ID != newCol.ID {
		job.State = model.JobStateRollingback
		return ver, dbterror.ErrColumnInChange.GenWithStackByArgs(oldCol.Name, newCol.ID)
	}

	// For the first time we get here, just add the flag
	// and check the existing data in the next round.
	if !hasModifyFlag(oldCol) {
		if isNullToNotNullChange(oldCol, newCol) {
			oldCol.AddFlag(mysql.PreventNullInsertFlag)
		}
		if !isMetaOnlyChange(tblInfo, oldCol, newCol) {
			oldCol.ChangingFieldType = &newCol.FieldType
		}
		return updateVersionAndTableInfoWithCheck(jobCtx, job, tblInfo, true)
	}

	// Second time we get here, do the data check.
	checked, err := checkModifyColumnData(
		jobCtx.stepCtx, w,
		dbInfo.Name, tblInfo.Name,
		oldCol, newCol, true)

	// If existing data is in range, we continue running without row reorg.
	// The flag is retained, so string with trailing spaces still can't be inserted.
	if err == nil {
		args.ModifyColumnType = resolveModifyColumnTypeAfterPrecheck(tblInfo, oldCol, newCol, args.ModifyColumnType, job.SQLMode)
		logutil.DDLLogger().Info("precheck done, change modify type",
			zap.String("query", job.Query),
			zap.String("oldColumnName", args.OldColumnName.L),
			zap.Int64("oldColumnID", oldCol.ID),
			zap.String("type", model.ModifyTypeToString(args.ModifyColumnType)),
		)
		return ver, nil
	}

	// Meet error during checking, let outer side handle it.
	if !checked {
		return ver, errors.Trace(err)
	}

	// Fallback to normal reorg type.
	oldCol.DelFlag(mysql.PreventNullInsertFlag)
	oldCol.ChangingFieldType = nil
	ver, err = updateVersionAndTableInfoWithCheck(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	logutil.DDLLogger().Info("precheck done, fallback to normal reorg",
		zap.String("query", job.Query),
		zap.String("oldColumnName", args.OldColumnName.L),
		zap.Int64("oldColumnID", oldCol.ID),
	)
	args.ModifyColumnType = model.ModifyTypeReorg
	return ver, nil
}

// doModifyColumnWithCheck updates the column information and reorders all columns with data check.
func (w *worker) doModifyColumnWithCheck(
	jobCtx *jobContext,
	job *model.Job,
	dbInfo *model.DBInfo,
	tblInfo *model.TableInfo,
	newCol, oldCol *model.ColumnInfo,
	pos *ast.ColumnPosition,
) (ver int64, _ error) {
	if oldCol.ID != newCol.ID {
		job.State = model.JobStateRollingback
		return ver, dbterror.ErrColumnInChange.GenWithStackByArgs(oldCol.Name, newCol.ID)
	}

	// For the first time we get here, just add the flag
	// and check the existing data in the next round.
	if !hasModifyFlag(oldCol) {
		failpoint.InjectCall("beforeDoModifyColumnSkipReorgCheck")
		if isNullToNotNullChange(oldCol, newCol) {
			oldCol.AddFlag(mysql.PreventNullInsertFlag)
		}
		if !isMetaOnlyChange(tblInfo, oldCol, newCol) {
			oldCol.ChangingFieldType = &newCol.FieldType
		}
		return updateVersionAndTableInfoWithCheck(jobCtx, job, tblInfo, true)
	}

	checked, err := checkModifyColumnData(
		jobCtx.stepCtx, w,
		dbInfo.Name, tblInfo.Name,
		oldCol, newCol,
		!isMetaOnlyChange(tblInfo, oldCol, newCol),
	)
	if err != nil {
		// If checked is true, it means we have done the check and found invalid data.
		// Otherwise, it means we meet some internal error, just let outer side handle it (like retry).
		if checked {
			job.State = model.JobStateRollingback
		}
		return ver, errors.Trace(err)
	}

	failpoint.InjectCall("afterDoModifyColumnSkipReorgCheck")

	if job.MultiSchemaInfo != nil && job.MultiSchemaInfo.Revertible {
		job.MarkNonRevertible()
		// Store the mark and enter the next DDL handling loop.
		return updateVersionAndTableInfoWithCheck(jobCtx, job, tblInfo, false)
	}

	return w.finishModifyColumnWithoutReorg(jobCtx, job, tblInfo, newCol, oldCol, pos)
}

// preserveOriginDefaultValue retains oldCol's origin default value when
// MODIFY COLUMN reuses existing row storage without rewriting rows.
func preserveOriginDefaultValue(newCol, oldCol *model.ColumnInfo) error {
	newCol.OriginDefaultValue = oldCol.OriginDefaultValue
	newCol.OriginDefaultValueBit = oldCol.OriginDefaultValueBit
	newCol.Version = oldCol.Version
	if newCol.GetOriginDefaultValue() == nil || oldCol.FieldType.Equals(&newCol.FieldType) {
		return nil
	}
	ctx := exprctx.CtxWithHandleTruncateErrLevel(newReorgExprCtx(), errctx.LevelError)
	if isStringStorageType(oldCol.GetType()) && isStringStorageType(newCol.GetType()) {
		// Older versions could leave an oversized origin default after narrowing.
		// Decode it as SELECT would, then enforce the target length strictly.
		readCtx := exprctx.CtxWithHandleTruncateErrLevel(ctx, errctx.LevelWarn)
		value, err := table.GetColOriginDefaultValue(readCtx, oldCol)
		if err != nil {
			return errors.Trace(err)
		}
		converted, err := table.CastColumnValue(ctx, value, newCol, false, false)
		if err == nil {
			newCol.OriginDefaultValue = converted.GetString()
			return nil
		}
	} else if _, err := table.GetColOriginDefaultValue(ctx, newCol); err == nil {
		return nil
	}
	// A narrowed type can exclude an unused origin default. Data validation
	// already checked every row that still depends on it.
	newCol.OriginDefaultValue = nil
	newCol.OriginDefaultValueBit = nil
	return nil
}

func adjustTableInfoAfterModifyColumn(
	tblInfo *model.TableInfo, newCol, oldCol *model.ColumnInfo, pos *ast.ColumnPosition) error {
	// We need the latest column's offset and state. This information can be obtained from the store.
	newCol.Offset = oldCol.Offset
	newCol.State = oldCol.State
	// An earlier job or subjob may have published or dropped an index since submission.
	keyFlags := mysql.PriKeyFlag | mysql.UniqueKeyFlag | mysql.MultipleKeyFlag
	if mysql.HasPriKeyFlag(oldCol.GetFlag()) {
		// A concurrent ADD PRIMARY KEY may have made the column NOT NULL.
		keyFlags |= mysql.NotNullFlag
	}
	newCol.SetFlag(newCol.GetFlag()&^keyFlags | oldCol.GetFlag()&keyFlags)
	if err := preserveOriginDefaultValue(newCol, oldCol); err != nil {
		return err
	}
	if pos != nil && pos.RelativeColumn != nil && oldCol.Name.L == pos.RelativeColumn.Name.L {
		// For cases like `modify column b after b`, it should report this error.
		return errors.Trace(infoschema.ErrColumnNotExists.GenWithStackByArgs(oldCol.Name, tblInfo.Name))
	}
	destOffset, err := LocateOffsetToMove(oldCol.Offset, pos, tblInfo)
	if err != nil {
		return errors.Trace(infoschema.ErrColumnNotExists.GenWithStackByArgs(oldCol.Name, tblInfo.Name))
	}
	tblInfo.Columns[oldCol.Offset] = newCol
	tblInfo.MoveColumnInfo(oldCol.Offset, destOffset)
	updateNewIdxColsNameOffset(tblInfo.Indices, oldCol.Name, newCol)
	updateFKInfoWhenModifyColumn(tblInfo, oldCol.Name, newCol.Name)
	updateTTLInfoWhenModifyColumn(tblInfo, oldCol.Name, newCol.Name)
	return nil
}

func updateFKInfoWhenModifyColumn(tblInfo *model.TableInfo, oldCol, newCol ast.CIStr) {
	if oldCol.L == newCol.L {
		return
	}
	for _, fk := range tblInfo.ForeignKeys {
		for i := range fk.Cols {
			if fk.Cols[i].L == oldCol.L {
				fk.Cols[i] = newCol
			}
		}
	}
}

func updateTTLInfoWhenModifyColumn(tblInfo *model.TableInfo, oldCol, newCol ast.CIStr) {
	if oldCol.L == newCol.L {
		return
	}
	if tblInfo.TTLInfo != nil {
		if tblInfo.TTLInfo.ColumnName.L == oldCol.L {
			tblInfo.TTLInfo.ColumnName = newCol
		}
	}
}

func adjustForeignKeyChildTableInfoAfterModifyColumn(infoCache *infoschema.InfoCache, t *meta.Mutator, job *model.Job, tblInfo *model.TableInfo, newCol, oldCol *model.ColumnInfo) ([]schemaIDAndTableInfo, error) {
	if !vardef.EnableForeignKey.Load() || newCol.Name.L == oldCol.Name.L {
		return nil, nil
	}
	is := infoCache.GetLatest()
	referredFKs := is.GetTableReferredForeignKeys(job.SchemaName, tblInfo.Name.L)
	if len(referredFKs) == 0 {
		return nil, nil
	}
	fkh := newForeignKeyHelper()
	fkh.addLoadedTable(job.SchemaName, tblInfo.Name.L, job.SchemaID, tblInfo)
	for _, referredFK := range referredFKs {
		info, err := fkh.getTableFromStorage(is, t, referredFK.ChildSchema, referredFK.ChildTable)
		if err != nil {
			if infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err) {
				continue
			}
			return nil, err
		}
		fkInfo := model.FindFKInfoByName(info.tblInfo.ForeignKeys, referredFK.ChildFKName.L)
		if fkInfo == nil {
			continue
		}
		for i := range fkInfo.RefCols {
			if fkInfo.RefCols[i].L == oldCol.Name.L {
				fkInfo.RefCols[i] = newCol.Name
			}
		}
	}
	infoList := make([]schemaIDAndTableInfo, 0, len(fkh.loaded))
	for _, info := range fkh.loaded {
		if info.tblInfo.ID == tblInfo.ID {
			continue
		}
		infoList = append(infoList, info)
	}
	return infoList, nil
}

// checkModifyColumnData checks the values of the old column data
func checkModifyColumnData(
	ctx context.Context,
	w *worker,
	dbName, tblName ast.CIStr,
	oldCol, changingCol *model.ColumnInfo,
	checkValueRange bool,
) (checked bool, err error) {
	// Get sessionctx from context resource pool.
	var sctx sessionctx.Context
	sctx, err = w.sessPool.Get()
	if err != nil {
		return false, errors.Trace(err)
	}
	defer w.sessPool.Put(sctx)

	sql := buildCheckSQLFromModifyColumn(dbName, tblName, oldCol, changingCol, checkValueRange)
	if sql == "" {
		return false, nil
	}

	delayForAsyncCommit()
	rows, _, err := sctx.GetRestrictedSQLExecutor().ExecRestrictedSQL(ctx, nil, sql)
	if err != nil {
		return false, errors.Trace(err)
	}
	if len(rows) != 0 {
		if rows[0].IsNull(0) {
			return true, dbterror.ErrInvalidUseOfNull
		}

		datum := rows[0].GetDatum(0, &oldCol.FieldType)
		dStr := datumToStringNoErr(datum)
		return true, types.ErrTruncated.GenWithStack("Data truncated for column '%s', value is '%s'", oldCol.Name.L, dStr)
	}

	return true, nil
}

// buildCheckSQLFromModifyColumn builds the SQL to check whether the data
// is valid after modifying to new type.
func buildCheckSQLFromModifyColumn(
	dbName, tblName ast.CIStr,
	oldCol, changingCol *model.ColumnInfo,
	checkValueRange bool,
) string {
	oldTp := oldCol.GetType()
	changingTp := changingCol.GetType()

	var conditions []string
	template := "SELECT %s FROM %s WHERE %s LIMIT 1"
	checkColName := sqlescape.MustEscapeSQL("%n", oldCol.Name.O)
	tableName := sqlescape.MustEscapeSQL("%n.%n", dbName.O, tblName.O)

	if checkValueRange {
		if mysql.IsIntegerType(oldTp) && mysql.IsIntegerType(changingTp) {
			// Integer conversion
			conditions = append(conditions, buildCheckRangeForIntegerTypes(oldCol, changingCol))
		} else {
			lengthFunc := "CHAR_LENGTH"
			if stringLengthInBytes(changingCol) {
				lengthFunc = "LENGTH"
			}
			conditions = append(conditions, fmt.Sprintf("%s(%s) > %d", lengthFunc, checkColName, changingCol.GetFlen()))
			if needsTrailingSpaceCheck(oldCol, changingCol) {
				conditions = append(conditions, fmt.Sprintf("%s LIKE '%% '", checkColName))
			}
		}
	}

	if isNullToNotNullChange(oldCol, changingCol) {
		if !(oldTp != mysql.TypeTimestamp && changingTp == mysql.TypeTimestamp) {
			conditions = append(conditions, fmt.Sprintf("%s IS NULL", checkColName))
		}
	}

	if len(conditions) == 0 {
		return ""
	}

	return fmt.Sprintf(template, checkColName, tableName, strings.Join(conditions, " OR "))
}

// buildCheckRangeForIntegerTypes builds the range check condition for integer type conversion.
func buildCheckRangeForIntegerTypes(oldCol, changingCol *model.ColumnInfo) string {
	changingTp := changingCol.GetType()
	changingUnsigned := mysql.HasUnsignedFlag(changingCol.GetFlag())

	columnName := sqlescape.MustEscapeSQL("%n", oldCol.Name.O)

	if changingUnsigned {
		upperBound := types.IntegerUnsignedUpperBound(changingTp)
		return fmt.Sprintf("(%s < 0 OR %s > %d)", columnName, columnName, upperBound)
	}

	lowerBound := types.IntegerSignedLowerBound(changingTp)
	upperBound := types.IntegerSignedUpperBound(changingTp)
	return fmt.Sprintf("(%s < %d OR %s > %d)", columnName, lowerBound, columnName, upperBound)
}

// reorderChangingIdx reorders the changing index infos to match the order of old index infos.
func reorderChangingIdx(oldIdxInfos []*model.IndexInfo, changingIdxInfos []*model.IndexInfo) {
	nameToChanging := make(map[string]*model.IndexInfo, len(changingIdxInfos))
	for _, cIdx := range changingIdxInfos {
		origName := cIdx.Name.O
		if cIdx.State != model.StatePublic {
			origName = cIdx.GetChangingOriginName()
		}
		nameToChanging[origName] = cIdx
	}

	for i, oldIdx := range oldIdxInfos {
		changingIdxInfos[i] = nameToChanging[oldIdx.GetRemovingOriginName()]
	}
}

func (w *worker) doModifyColumnTypeWithData(
	jobCtx *jobContext,
	job *model.Job,
	dbInfo *model.DBInfo,
	tblInfo *model.TableInfo,
	changingCol, oldCol *model.ColumnInfo,
	args *model.ModifyColumnArgs,
) (ver int64, _ error) {
	colName, pos := args.Column.Name, args.Position

	var err error
	originalState := changingCol.State
	targetCol := changingCol.Clone()
	targetCol.Name = colName
	changingIdxs := buildRelatedIndexInfos(tblInfo, changingCol.ID)
	switch changingCol.State {
	case model.StateNone:
		err = validatePosition(tblInfo, oldCol, pos)
		if err != nil {
			job.State = model.JobStateRollingback
			return ver, errors.Trace(err)
		}
		// Column from null to not null.
		if isNullToNotNullChange(oldCol, changingCol) {
			oldCol.AddFlag(mysql.PreventNullInsertFlag)
		}
		// none -> delete only
		updateObjectState(changingCol, changingIdxs, model.StateDeleteOnly)
		job.ReorgMeta.Stage = model.ReorgStageModifyColumnUpdateColumn
		err = initForReorgIndexes(w, job, changingIdxs)
		if err != nil {
			job.State = model.JobStateRollingback
			return ver, errors.Trace(err)
		}
		failpoint.Inject("mockInsertValueAfterCheckNull", func(val failpoint.Value) {
			if valStr, ok := val.(string); ok {
				var sctx sessionctx.Context
				sctx, err := w.sessPool.Get()
				if err != nil {
					failpoint.Return(ver, err)
				}
				defer w.sessPool.Put(sctx)

				ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
				//nolint:forcetypeassert
				_, _, err = sctx.GetRestrictedSQLExecutor().ExecRestrictedSQL(ctx, nil, valStr)
				if err != nil {
					job.State = model.JobStateCancelled
					failpoint.Return(ver, err)
				}
			}
		})
		ver, err = updateVersionAndTableInfoWithCheck(jobCtx, job, tblInfo, originalState != changingCol.State)
		if err != nil {
			return ver, errors.Trace(err)
		}
		// Make sure job args change after `updateVersionAndTableInfoWithCheck`, otherwise, the job args will
		// be updated in `updateDDLJob` even if it meets an error in `updateVersionAndTableInfoWithCheck`.
		job.SchemaState = model.StateDeleteOnly
		getBackfillProgressByTableID(tblInfo.ID, metrics.LblModifyColumn, job.SchemaName, tblInfo.Name.String(), args.OldColumnName.O).Set(0)
		args.ChangingColumn = changingCol
		args.ChangingIdxs = changingIdxs
		failpoint.InjectCall("modifyColumnTypeWithData", job, args)
		job.FillArgs(args)
	case model.StateDeleteOnly:
		// Column from null to not null.
		if isNullToNotNullChange(oldCol, changingCol) {
			checked, err := checkModifyColumnData(
				jobCtx.stepCtx, w,
				dbInfo.Name, tblInfo.Name,
				oldCol, args.Column, false)
			if err != nil {
				if checked {
					job.State = model.JobStateRollingback
				}
				return ver, errors.Trace(err)
			}
		}
		// delete only -> write only
		updateObjectState(changingCol, changingIdxs, model.StateWriteOnly)
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, originalState != changingCol.State)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.SchemaState = model.StateWriteOnly
		failpoint.InjectCall("afterModifyColumnStateDeleteOnly", job.ID)
	case model.StateWriteOnly:
		// write only -> reorganization
		updateObjectState(changingCol, changingIdxs, model.StateWriteReorganization)
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, originalState != changingCol.State)
		if err != nil {
			return ver, errors.Trace(err)
		}
		// Initialize SnapshotVer to 0 for later reorganization check.
		job.SnapshotVer = 0
		job.SchemaState = model.StateWriteReorganization
	case model.StateWriteReorganization:
		tbl, err := getTable(jobCtx.getAutoIDRequirement(), dbInfo.ID, tblInfo)
		if err != nil {
			return ver, errors.Trace(err)
		}
		switch job.ReorgMeta.AnalyzeState {
		case model.AnalyzeStateNone:
			if job.ReorgMeta.Stage == model.ReorgStageNone {
				// Jobs created before staged reorg can reach this state without a stage.
				stage := model.ReorgStageModifyColumnUpdateColumn
				if job.SnapshotVer != 0 && len(changingIdxs) == 1 {
					sctx, err := w.sessPool.Get()
					if err != nil {
						return ver, errors.Trace(err)
					}
					element, _, _, _, err := newReorgHandler(sess.NewSession(sctx)).GetDDLReorgHandle(job)
					w.sessPool.Put(sctx)
					if err != nil && !meta.ErrDDLReorgElementNotExist.Equal(err) {
						return ver, errors.Trace(err)
					}
					// The current index worker builds all changing indexes together, so
					// only a single index can resume from a legacy index checkpoint.
					if err == nil && element != nil && bytes.Equal(element.TypeKey, meta.IndexElementKey) && element.ID == changingIdxs[0].ID {
						stage = model.ReorgStageModifyColumnRecreateIndex
					}
				}
				// Legacy indexes require transactional backfill, even when a
				// multi-schema parent enabled fast reorg before backfill started.
				job.ReorgMeta.ReorgTp = model.ReorgTypeTxn
				job.ReorgMeta.Stage = stage
			}
			switch job.ReorgMeta.Stage {
			case model.ReorgStageModifyColumnUpdateColumn:
				var done bool
				reorgElements := BuildElements(changingCol, changingIdxs)
				done, ver, err = doReorgWorkForModifyColumn(jobCtx, w, job, tbl, oldCol, reorgElements)
				if !done {
					return ver, err
				}
				// The row reorg persists only a job-stage change, so account the
				// RU staged by its backfill transactions here.
				accountPendingReorgRU(jobCtx, job, err)
				if len(changingIdxs) > 0 {
					job.SnapshotVer = 0
					job.ReorgMeta.Stage = model.ReorgStageModifyColumnRecreateIndex
				} else {
					job.ReorgMeta.Stage = model.ReorgStageModifyColumnCompleted
				}
			case model.ReorgStageModifyColumnRecreateIndex:
				var done bool
				done, ver, err = doReorgWorkForCreateIndex(w, jobCtx, job, tbl, changingIdxs)
				if !done {
					return ver, err
				}
				job.ReorgMeta.Stage = model.ReorgStageModifyColumnCompleted
			case model.ReorgStageModifyColumnCompleted:
				// For multi-schema change, analyze is done by parent job.
				if job.MultiSchemaInfo == nil && checkNeedAnalyze(job, tblInfo) {
					job.ReorgMeta.AnalyzeState = model.AnalyzeStateRunning
				} else {
					job.ReorgMeta.AnalyzeState = model.AnalyzeStateSkipped
					checkAndMarkNonRevertible(job)
				}
			}
		case model.AnalyzeStateRunning:
			intest.Assert(job.MultiSchemaInfo == nil, "multi schema change shouldn't reach here")
			w.startAnalyzeAndWait(job, tblInfo)
		case model.AnalyzeStateDone, model.AnalyzeStateSkipped, model.AnalyzeStateTimeout, model.AnalyzeStateFailed:
			failpoint.InjectCall("afterReorgWorkForModifyColumn")
			oldIdxInfos := buildRelatedIndexInfos(tblInfo, oldCol.ID)
			if tblInfo.TTLInfo != nil {
				updateTTLInfoWhenModifyColumn(tblInfo, oldCol.Name, colName)
			}
			changingIdxInfos := buildRelatedIndexInfos(tblInfo, changingCol.ID)
			intest.Assert(len(oldIdxInfos) == len(changingIdxInfos))

			// In multi-schema change, the order of changingIdxInfos may not be the same as oldIdxInfos,
			// because we will allocate new indexID for previous temp index.
			reorderChangingIdx(oldIdxInfos, changingIdxInfos)

			if err := w.syncMaskingPolicyForModifiedColumn(jobCtx, tblInfo, oldCol, targetCol); err != nil {
				return ver, err
			}
			updateObjectState(oldCol, oldIdxInfos, model.StateWriteOnly)
			updateObjectState(changingCol, changingIdxInfos, model.StatePublic)
			markOldObjectRemoving(oldCol, changingCol, oldIdxInfos, changingIdxInfos, colName)
			moveChangingColumnToDest(tblInfo, oldCol, changingCol, pos)
			moveOldColumnToBack(tblInfo, oldCol)
			moveIndexInfoToDest(tblInfo, changingCol, oldIdxInfos, changingIdxInfos)
			updateModifyingCols(oldCol, changingCol)

			job.SchemaState = model.StatePublic
			ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
			if err != nil {
				return ver, errors.Trace(err)
			}
		}
	case model.StatePublic:
		oldIdxInfos := buildRelatedIndexInfos(tblInfo, oldCol.ID)
		switch oldCol.State {
		case model.StateWriteOnly:
			updateObjectState(oldCol, oldIdxInfos, model.StateDeleteOnly)
			moveOldColumnToBack(tblInfo, oldCol)
			ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
			if err != nil {
				return ver, errors.Trace(err)
			}
		case model.StateDeleteOnly:
			removedIdxIDs := removeOldObjects(tblInfo, oldCol, oldIdxInfos)
			removedIdxIDs = append(removedIdxIDs, getIngestTempIndexIDs(job, changingIdxs)...)
			analyzed := job.ReorgMeta.AnalyzeState == model.AnalyzeStateDone
			modifyColumnEvent := notifier.NewModifyColumnEvent(tblInfo, []*model.ColumnInfo{changingCol}, analyzed)
			err = asyncNotifyEvent(jobCtx, modifyColumnEvent, job, noSubJob, w.sess)
			if err != nil {
				return ver, errors.Trace(err)
			}

			ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
			if err != nil {
				return ver, errors.Trace(err)
			}
			// Finish this job.
			job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
			// Refactor the job args to add the old index ids into delete range table.
			rmIdxs := append(removedIdxIDs, args.RedundantIdxs...)
			args.IndexIDs = rmIdxs
			newIdxIDs := make([]int64, 0, len(changingIdxs))
			for _, idx := range changingIdxs {
				newIdxIDs = append(newIdxIDs, idx.ID)
			}
			args.NewIndexIDs = newIdxIDs
			args.PartitionIDs = getPartitionIDs(tblInfo)
			job.FillFinishedArgs(args)
		default:
			errMsg := fmt.Sprintf("unexpected column state %s in modify column job", oldCol.State)
			intest.Assert(false, errMsg)
			return ver, errors.Errorf("%s", errMsg)
		}
	default:
		err = dbterror.ErrInvalidDDLState.GenWithStackByArgs("column", changingCol.State)
	}
	return ver, errors.Trace(err)
}

func (w *worker) doModifyColumnIndexReorg(
	jobCtx *jobContext,
	job *model.Job,
	dbInfo *model.DBInfo,
	tblInfo *model.TableInfo,
	oldCol *model.ColumnInfo,
	args *model.ModifyColumnArgs,
) (ver int64, err error) {
	colName, pos := args.Column.Name, args.Position

	allIdxs := buildRelatedIndexInfos(tblInfo, oldCol.ID)
	oldIdxInfos := make([]*model.IndexInfo, 0, len(allIdxs)/2)
	changingIdxInfos := make([]*model.IndexInfo, 0, len(allIdxs)/2)

	if job.SchemaState == model.StatePublic {
		// The constraint that the first half of allIdxs is oldIdxInfos and
		// the second half is changingIdxInfos isn't true now, so we need to
		// find the oldIdxInfos again.
		for _, idx := range allIdxs {
			if idx.IsRemoving() {
				oldIdxInfos = append(oldIdxInfos, idx)
			}
		}
	} else {
		changingIdxInfos = allIdxs[len(allIdxs)/2:]
		oldIdxInfos = allIdxs[:len(allIdxs)/2]
	}

	finishFunc := func() (ver int64, err error) {
		removedIdxIDs := make([]int64, 0, len(oldIdxInfos))
		for _, idx := range oldIdxInfos {
			removedIdxIDs = append(removedIdxIDs, idx.ID)
		}
		removedIdxIDs = append(removedIdxIDs, getIngestTempIndexIDs(job, changingIdxInfos)...)
		removeOldIndexes(tblInfo, oldIdxInfos)
		oldCol.ChangingFieldType = nil
		oldCol.DelFlag(mysql.PreventNullInsertFlag)

		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		// Finish this job.
		job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
		// Refactor the job args to add the old index ids into delete range table.
		rmIdxs := append(removedIdxIDs, args.RedundantIdxs...)
		args.IndexIDs = rmIdxs
		args.PartitionIDs = getPartitionIDs(tblInfo)
		job.FillFinishedArgs(args)
		return ver, nil
	}

	switch job.SchemaState {
	case model.StateNone:
		if isNullToNotNullChange(oldCol, args.Column) {
			oldCol.AddFlag(mysql.PreventNullInsertFlag)
		}
		oldCol.ChangingFieldType = &args.Column.FieldType
		// none -> delete only
		updateObjectState(nil, changingIdxInfos, model.StateDeleteOnly)
		job.ReorgMeta.Stage = model.ReorgStageModifyColumnUpdateColumn
		err := initForReorgIndexes(w, job, changingIdxInfos)
		if err != nil {
			job.State = model.JobStateRollingback
			return ver, errors.Trace(err)
		}
		ver, err = updateVersionAndTableInfoWithCheck(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.SchemaState = model.StateDeleteOnly
		getBackfillProgressByTableID(tblInfo.ID, metrics.LblModifyColumn, job.SchemaName, tblInfo.Name.String(), args.OldColumnName.O).Set(0)
		args.ChangingIdxs = changingIdxInfos
		failpoint.InjectCall("modifyColumnTypeWithData", job, args)
		job.FillArgs(args)
	case model.StateDeleteOnly:
		checked, err := checkModifyColumnData(
			jobCtx.stepCtx, w,
			dbInfo.Name, tblInfo.Name,
			oldCol, args.Column, true)
		if err != nil {
			if checked {
				job.State = model.JobStateRollingback
			}
			return ver, errors.Trace(err)
		}

		// delete only -> write only
		updateObjectState(nil, changingIdxInfos, model.StateWriteOnly)
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.SchemaState = model.StateWriteOnly
		failpoint.InjectCall("afterModifyColumnStateDeleteOnly", job.ID)
	case model.StateWriteOnly:
		// write only -> reorganization
		updateObjectState(nil, changingIdxInfos, model.StateWriteReorganization)
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		// Initialize SnapshotVer to 0 for later reorganization check.
		job.SnapshotVer = 0
		job.SchemaState = model.StateWriteReorganization
	case model.StateWriteReorganization:
		tbl, err := getTable(jobCtx.getAutoIDRequirement(), dbInfo.ID, tblInfo)
		if err != nil {
			return ver, errors.Trace(err)
		}
		switch job.ReorgMeta.AnalyzeState {
		case model.AnalyzeStateNone:
			switch job.ReorgMeta.Stage {
			case model.ReorgStageModifyColumnUpdateColumn:
				// Now row reorg
				job.SnapshotVer = 0
				job.ReorgMeta.Stage = model.ReorgStageModifyColumnRecreateIndex
			case model.ReorgStageModifyColumnRecreateIndex:
				var done bool
				done, ver, err = doReorgWorkForCreateIndex(w, jobCtx, job, tbl, changingIdxInfos)
				if !done {
					return ver, err
				}
				job.ReorgMeta.Stage = model.ReorgStageModifyColumnCompleted
			case model.ReorgStageModifyColumnCompleted:
				// For multi-schema change, analyze is done by parent job.
				if job.MultiSchemaInfo == nil && checkNeedAnalyze(job, tblInfo) {
					job.ReorgMeta.AnalyzeState = model.AnalyzeStateRunning
				} else {
					job.ReorgMeta.AnalyzeState = model.AnalyzeStateSkipped
					checkAndMarkNonRevertible(job)
				}
			}
		case model.AnalyzeStateRunning:
			intest.Assert(job.MultiSchemaInfo == nil, "multi schema change shouldn't reach here")
			w.startAnalyzeAndWait(job, tblInfo)
		case model.AnalyzeStateDone, model.AnalyzeStateSkipped, model.AnalyzeStateTimeout, model.AnalyzeStateFailed:
			failpoint.InjectCall("afterReorgWorkForModifyColumn")
			reorderChangingIdx(oldIdxInfos, changingIdxInfos)
			oldTp := oldCol.FieldType
			oldName := oldCol.Name
			oldID := oldCol.ID
			newCol := args.Column.Clone()
			if err := preserveOriginDefaultValue(newCol, oldCol); err != nil {
				return ver, err
			}
			tblInfo.Columns[oldCol.Offset] = newCol
			tblInfo.Columns[oldCol.Offset].ChangingFieldType = &oldTp
			tblInfo.Columns[oldCol.Offset].Offset = oldCol.Offset
			tblInfo.Columns[oldCol.Offset].ID = oldID
			tblInfo.Columns[oldCol.Offset].State = model.StatePublic
			oldCol = tblInfo.Columns[oldCol.Offset]

			updateObjectState(nil, oldIdxInfos, model.StateWriteOnly)
			updateObjectState(nil, changingIdxInfos, model.StatePublic)
			moveChangingColumnToDest(tblInfo, oldCol, oldCol, pos)
			moveIndexInfoToDest(tblInfo, oldCol, oldIdxInfos, changingIdxInfos)
			markOldIndexesRemoving(oldIdxInfos, changingIdxInfos)
			for i, idx := range changingIdxInfos {
				for j, idxCol := range idx.Columns {
					if idxCol.Name.L == oldName.L {
						oldIdxInfos[i].Columns[j].Name = colName
						oldIdxInfos[i].Columns[j].Offset = oldCol.Offset
						oldIdxInfos[i].Columns[j].UseChangingType = true
						changingIdxInfos[i].Columns[j].Name = colName
						changingIdxInfos[i].Columns[j].Offset = oldCol.Offset
						changingIdxInfos[i].Columns[j].UseChangingType = false
					}
				}
			}
			job.SchemaState = model.StatePublic
			ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
			if err != nil {
				return ver, errors.Trace(err)
			}
		}
	case model.StatePublic:
		if len(oldIdxInfos) == 0 {
			// All the old indexes has been deleted by previous modify column,
			// we can just finish the job.
			return finishFunc()
		}

		switch oldIdxInfos[0].State {
		case model.StateWriteOnly:
			updateObjectState(nil, oldIdxInfos, model.StateDeleteOnly)
			return updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		case model.StateDeleteOnly:
			return finishFunc()
		default:
			errMsg := fmt.Sprintf("unexpected column state %s in modify column job", oldCol.State)
			intest.Assert(false, errMsg)
			return ver, errors.Errorf("%s", errMsg)
		}
	default:
		err = dbterror.ErrInvalidDDLState.GenWithStackByArgs("column", oldIdxInfos[0].State)
	}
	return ver, errors.Trace(err)
}

// checkAndMarkNonRevertible should be called when the job is in the final revertible state before public.
func checkAndMarkNonRevertible(job *model.Job) {
	// previously, when reorg is done, and before we set the state to public, we need all other sub-task to
	// be ready as well which is via setting this job as NornRevertible, then we can continue skip current
	// sub and process the others.
	// And when all sub-task are ready, which means each of them could be public in one more ddl round. And
	// in onMultiSchemaChange, we just give all sub-jobs each one more round to public the schema, and only
	// use the schema version generated once.
	if job.MultiSchemaInfo != nil && job.MultiSchemaInfo.Revertible {
		job.MarkNonRevertible()
	}
}

func doReorgWorkForModifyColumn(
	jobCtx *jobContext,
	w *worker, job *model.Job, tbl table.Table,
	oldCol *model.ColumnInfo, elements []*meta.Element,
) (done bool, ver int64, err error) {
	sctx, err1 := w.sessPool.Get()
	if err1 != nil {
		err = errors.Trace(err1)
		return
	}
	defer w.sessPool.Put(sctx)
	rh := newReorgHandler(sess.NewSession(sctx))
	dbInfo, err := jobCtx.metaMut.GetDatabase(job.SchemaID)
	if err != nil {
		return false, ver, errors.Trace(err)
	}
	reorgInfo, err := getReorgInfo(jobCtx.oldDDLCtx.jobContext(job.ID, job.ReorgMeta),
		jobCtx, rh, job, dbInfo, tbl, elements, false)
	if err != nil || reorgInfo == nil || reorgInfo.first {
		// If we run reorg firstly, we should update the job snapshot version
		// and then run the reorg next time.
		return false, ver, errors.Trace(err)
	}

	// Inject a failpoint so that we can pause here and do verification on other components.
	// With a failpoint-enabled version of TiDB, you can trigger this failpoint by the following command:
	// enable: curl -X PUT -d "pause" "http://127.0.0.1:10080/fail/github.com/pingcap/tidb/pkg/ddl/mockDelayInModifyColumnTypeWithData".
	// disable: curl -X DELETE "http://127.0.0.1:10080/fail/github.com/pingcap/tidb/pkg/ddl/mockDelayInModifyColumnTypeWithData"
	failpoint.Inject("mockDelayInModifyColumnTypeWithData", func() {})
	err = w.runReorgJob(jobCtx, reorgInfo, tbl.Meta(), func() (addIndexErr error) {
		defer util.Recover(metrics.LabelDDL, "onModifyColumn",
			func() {
				addIndexErr = dbterror.ErrCancelledDDLJob.GenWithStack("modify table `%v` column `%v` panic", tbl.Meta().Name, oldCol.Name)
			}, false)
		return w.modifyTableColumn(jobCtx, tbl, reorgInfo)
	})
	if err != nil {
		if dbterror.ErrPausedDDLJob.Equal(err) {
			return false, ver, nil
		}

		if dbterror.ErrWaitReorgTimeout.Equal(err) {
			// If timeout, we should return, check for the owner and re-wait job done.
			return false, ver, nil
		}
		if kv.IsTxnRetryableError(err) || dbterror.ErrNotOwner.Equal(err) {
			return false, ver, errors.Trace(err)
		}
		if isRetryableModifyColumnReorgJobError(err, job.ErrorCount) {
			return false, ver, errors.Trace(err)
		}
		if err1 := rh.RemoveDDLReorgHandle(job, reorgInfo.elements); err1 != nil {
			logutil.DDLLogger().Warn("run modify column job failed, RemoveDDLReorgHandle failed, can't convert job to rollback",
				zap.String("job", job.String()), zap.Error(err1))
		}
		logutil.DDLLogger().Warn("run modify column job failed, convert job to rollback", zap.Stringer("job", job), zap.Error(err))
		job.State = model.JobStateRollingback
		return false, ver, errors.Trace(err)
	}
	return true, ver, nil
}

func isRetryableModifyColumnReorgJobError(err error, jobErrCnt int64) bool {
	if jobErrCnt+1 >= vardef.GetDDLErrorCountLimit() {
		return false
	}
	// Modify column reorg can return deterministic data conversion errors. Retrying unknown errors may
	// cause long retry loops and block the job from rolling back.
	return isRetryableError(err, false)
}

func generatedColumnDependencyError(colName ast.CIStr, hidden bool) error {
	if hidden {
		return dbterror.ErrDependentByFunctionalIndex.GenWithStackByArgs(colName.O)
	}
	return dbterror.ErrDependentByGeneratedColumn.GenWithStackByArgs(colName.O)
}

func checkModifyColumnWithGeneratedColumnsConstraint(allCols []*table.Column, oldColName ast.CIStr) error {
	for _, col := range allCols {
		if col.GeneratedExpr == nil {
			continue
		}
		dependedColNames := FindColumnNamesInExpr(col.GeneratedExpr.Internal())
		for _, name := range dependedColNames {
			if name.Name.L == oldColName.L {
				return generatedColumnDependencyError(oldColName, col.Hidden)
			}
		}
	}
	return nil
}

func preCheckPartitionModifiableColumn(sctx sessionctx.Context, t table.Table, col, newCol *table.Column) error {
	return checkPartitionModifiableColumn(sctx, t.Meta(), col.ColumnInfo, newCol.ColumnInfo)
}

func reCheckPartitionModifiableColumn(w *worker, tblInfo *model.TableInfo, col, newCol *model.ColumnInfo) error {
	if tblInfo.Partition == nil {
		return nil
	}
	sctx, err := w.sessPool.Get()
	if err != nil {
		return err
	}
	defer w.sessPool.Put(sctx)
	return checkPartitionModifiableColumn(sctx, tblInfo, col, newCol)
}

func checkPartitionModifiableColumn(
	sctx sessionctx.Context,
	tblInfo *model.TableInfo,
	col, newCol *model.ColumnInfo,
) error {
	// Check that the column change does not affect the partitioning column
	// It must keep the same type, int [unsigned], [var]char, date[time]
	if tblInfo.Partition == nil {
		return nil
	}

	if len(tblInfo.Partition.Columns) > 0 {
		for _, pc := range tblInfo.Partition.Columns {
			if strings.EqualFold(pc.L, col.Name.L) {
				return checkPartitionColumnModifiable(sctx, tblInfo, col, newCol)
			}
		}
		return nil
	}

	partCols, err := extractPartitionColumns(tblInfo.Partition.Expr, tblInfo)
	if err != nil {
		return errors.Trace(err)
	}
	for _, pc := range partCols {
		if strings.EqualFold(pc.Name.L, col.Name.L) {
			return checkPartitionColumnModifiable(sctx, tblInfo, col, newCol)
		}
	}
	return nil
}

func checkPartitionColumnModifiable(sctx sessionctx.Context, tblInfo *model.TableInfo, col, newCol *model.ColumnInfo) error {
	if col.Name.L != newCol.Name.L {
		return dbterror.ErrDependentByPartitionFunctional.GenWithStackByArgs(col.Name.L)
	}
	if !isColTypeAllowedAsPartitioningCol(tblInfo.Partition.Type, newCol.FieldType) {
		return dbterror.ErrNotAllowedTypeInPartition.GenWithStackByArgs(newCol.Name.O)
	}
	if newCol.FieldType.EvalType() != col.FieldType.EvalType() ||
		!isAllowedPartitionColumnFlagChange(col.FieldType.GetFlag(), newCol.FieldType.GetFlag()) ||
		newCol.FieldType.GetCollate() != col.FieldType.GetCollate() ||
		newCol.FieldType.GetCharset() != col.FieldType.GetCharset() {
		return partitionTypeChangeNotAllowedErr()
	}
	if err := checkPartitionColumnTypeChangeAllowlist(tblInfo, col, newCol); err != nil {
		return err
	}
	// Generate a new PartitionInfo and validate it together with the new column definition
	// Checks if all partition definition values are compatible.
	// Similar to what buildRangePartitionDefinitions would do in terms of checks.

	newTblInfo := *tblInfo
	// Replace col with newCol and see if we can generate a new SHOW CREATE TABLE
	// and reparse it and build new partition definitions (which will do additional
	// checks columns vs partition definition values
	newCols := make([]*model.ColumnInfo, 0, len(newTblInfo.Columns))
	for _, c := range newTblInfo.Columns {
		if c.ID == col.ID {
			newCols = append(newCols, newCol)
			continue
		}
		newCols = append(newCols, c)
	}
	newTblInfo.Columns = newCols

	var buf bytes.Buffer
	AppendPartitionInfo(tblInfo.GetPartitionInfo(), &buf, mysql.ModeNone)
	// Ignoring warnings
	stmt, _, err := parser.New().ParseSQL("ALTER TABLE t " + buf.String())
	if err != nil {
		// Should never happen!
		return dbterror.ErrUnsupportedModifyColumn.GenWithStack("cannot parse generated PartitionInfo")
	}
	at, ok := stmt[0].(*ast.AlterTableStmt)
	if !ok || len(at.Specs) != 1 || at.Specs[0].Partition == nil {
		return dbterror.ErrUnsupportedModifyColumn.GenWithStack("cannot parse generated PartitionInfo")
	}
	pAst := at.Specs[0].Partition
	_, err = buildPartitionDefinitionsInfo(
		exprctx.CtxWithHandleTruncateErrLevel(sctx.GetExprCtx(), errctx.LevelError),
		pAst.Definitions, &newTblInfo, uint64(len(newTblInfo.Partition.Definitions)),
	)
	if err != nil {
		return dbterror.ErrUnsupportedModifyColumn.GenWithStack("New column does not match partition definitions: %s", err.Error())
	}
	return nil
}

func isAllowedPartitionColumnFlagChange(oldFlag, newFlag uint) bool {
	if oldFlag == newFlag {
		return true
	}
	// Allow default-only change (NoDefaultValueFlag), and allow NOT NULL -> NULL.
	allowedChangedFlags := mysql.NoDefaultValueFlag
	if mysql.HasNotNullFlag(oldFlag) && !mysql.HasNotNullFlag(newFlag) {
		allowedChangedFlags |= mysql.NotNullFlag
	}
	return oldFlag&^allowedChangedFlags == newFlag&^allowedChangedFlags
}

type partitionExprColumnUsageKind byte

const (
	partitionExprColumnUsageKindNoFunc partitionExprColumnUsageKind = iota
	partitionExprColumnUsageKindToDays
	partitionExprColumnUsageKindExtract
	partitionExprColumnUsageKindUnsupported
)

func checkPartitionColumnTypeChangeAllowlist(tblInfo *model.TableInfo, col, newCol *model.ColumnInfo) error {
	pi := tblInfo.GetPartitionInfo()
	if pi == nil || !isPartitionColumnTypeChanged(col, newCol) {
		return nil
	}

	switch pi.Type {
	case ast.PartitionTypeKey:
		if isAllowedTypeChangeForKeyPartition(col, newCol) {
			return nil
		}
	case ast.PartitionTypeRange, ast.PartitionTypeList, ast.PartitionTypeHash:
		if len(pi.Columns) > 0 {
			if pi.Type == ast.PartitionTypeHash {
				return dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("unexpected HASH partition metadata with column list")
			}
			if isAllowedTypeChangeForRangeListColumnsPartition(col, newCol) {
				return nil
			}
			return partitionTypeChangeNotAllowedErr()
		}
		return checkTypeChangeForExprBasedPartition(pi.Expr, col, newCol)
	}
	return partitionTypeChangeNotAllowedErr()
}

func checkTypeChangeForExprBasedPartition(partExpr string, col, newCol *model.ColumnInfo) error {
	usageKinds := collectPartitionExprColumnUsageKinds(partExpr, col.Name.L)
	if usageKinds == nil {
		return partitionTypeChangeNotAllowedErr()
	}
	if _, hasUnsupported := usageKinds[partitionExprColumnUsageKindUnsupported]; hasUnsupported {
		return partitionTypeChangeNotAllowedErr()
	}
	if _, hasNoFunc := usageKinds[partitionExprColumnUsageKindNoFunc]; hasNoFunc {
		if !isAllowedTypeChangeForNoFuncExprPartition(col, newCol) {
			return partitionTypeChangeNotAllowedErr()
		}
	}
	if _, hasToDays := usageKinds[partitionExprColumnUsageKindToDays]; hasToDays {
		if !isAllowedTypeChangeForToDaysExprPartition(col, newCol) {
			return partitionTypeChangeNotAllowedErr()
		}
	}
	if _, hasExtract := usageKinds[partitionExprColumnUsageKindExtract]; hasExtract {
		if !isAllowedTypeChangeForExtractExprPartition(col, newCol) {
			return partitionTypeChangeNotAllowedErr()
		}
	}
	return nil
}

func classifyPartitionExprFuncUsage(fc *ast.FuncCallExpr) partitionExprColumnUsageKind {
	// Known funcs use fixed kinds.
	// Other funcs are unsupported now.
	switch fc.FnName.L {
	case ast.ToDays:
		return partitionExprColumnUsageKindToDays
	case ast.Extract:
		return partitionExprColumnUsageKindExtract
	default:
		return partitionExprColumnUsageKindUnsupported
	}
}

func collectPartitionExprColumnUsageKinds(partExpr, targetColumn string) map[partitionExprColumnUsageKind]struct{} {
	expr, err := generatedexpr.ParseExpression(partExpr)
	if err != nil {
		return nil
	}
	usageKinds := make(map[partitionExprColumnUsageKind]struct{})
	collectPartitionExprColumnUsageKindsFromExpr(expr, targetColumn, partitionExprColumnUsageKindNoFunc, usageKinds)
	if len(usageKinds) == 0 {
		return nil
	}
	return usageKinds
}

func collectPartitionExprColumnUsageKindsFromExpr(
	expr ast.ExprNode,
	targetColumn string,
	currentKind partitionExprColumnUsageKind,
	usageKinds map[partitionExprColumnUsageKind]struct{},
) {
	// Walk the partition expr tree with recursion.
	switch v := expr.(type) {
	case *ast.ColumnNameExpr:
		// Record this use only when the column name matches targetColumn.
		// Example that matches this if:
		// partExpr: "TO_DAYS(part_a_col) + 1", targetColumn: "part_a_col".
		if v.Name.Name.L == targetColumn {
			usageKinds[currentKind] = struct{}{}
		}
	case *ast.FuncCallExpr:
		// Any unsupported func on the path keeps this path unsupported.
		innerKind := mergePartitionExprUsageKind(currentKind, classifyPartitionExprFuncUsage(v))
		for _, arg := range v.Args {
			collectPartitionExprColumnUsageKindsFromExpr(arg, targetColumn, innerKind, usageKinds)
		}
	case *ast.ParenthesesExpr:
		// For "(x)", keep the same kind.
		// Example: "(TO_DAYS(a))" keeps kind "to_days" for "a".
		collectPartitionExprColumnUsageKindsFromExpr(v.Expr, targetColumn, currentKind, usageKinds)
	case *ast.BinaryOperationExpr:
		// Visit both sides for exprs like "a + b".
		collectPartitionExprColumnUsageKindsFromExpr(v.L, targetColumn, currentKind, usageKinds)
		collectPartitionExprColumnUsageKindsFromExpr(v.R, targetColumn, currentKind, usageKinds)
	case *ast.UnaryOperationExpr:
		// Visit unary expr like "-a".
		collectPartitionExprColumnUsageKindsFromExpr(v.V, targetColumn, currentKind, usageKinds)
	case ast.ValueExpr, *ast.TimeUnitExpr:
		// Literal values and EXTRACT units do not use partition columns.
		return
	default:
		usageKinds[partitionExprColumnUsageKindUnsupported] = struct{}{}
	}
}

func mergePartitionExprUsageKind(parentKind, funcKind partitionExprColumnUsageKind) partitionExprColumnUsageKind {
	// Keep unsupported once it appears in parent path or current func.
	// Example: FLOOR(TO_DAYS(a)) -> "a" stays unsupported.
	if parentKind == partitionExprColumnUsageKindUnsupported {
		return parentKind
	}
	return funcKind
}

func isAllowedTypeChangeForKeyPartition(col, newCol *model.ColumnInfo) bool {
	if isIntegerTypeWidening(col, newCol) {
		return true
	}
	if isStringLengthExtension(col, newCol) {
		return true
	}
	return isEnumSetTailAppend(col, newCol)
}

func isAllowedTypeChangeForRangeListColumnsPartition(col, newCol *model.ColumnInfo) bool {
	if isIntegerTypeWidening(col, newCol) {
		return true
	}
	if isTimeFspExtended(col, newCol) && (col.GetType() == mysql.TypeDuration || col.GetType() == mysql.TypeDatetime) {
		return true
	}
	if isStringLengthExtension(col, newCol) {
		return true
	}
	return false
}

func isAllowedTypeChangeForNoFuncExprPartition(col, newCol *model.ColumnInfo) bool {
	return isIntegerTypeWidening(col, newCol)
}

func isAllowedTypeChangeForToDaysExprPartition(col, newCol *model.ColumnInfo) bool {
	return isTimeFspExtended(col, newCol) && col.GetType() == mysql.TypeDatetime
}

func isAllowedTypeChangeForExtractExprPartition(col, newCol *model.ColumnInfo) bool {
	return isTimeFspExtended(col, newCol) &&
		(col.GetType() == mysql.TypeDuration || col.GetType() == mysql.TypeDatetime)
}

func isPartitionColumnTypeChanged(col, newCol *model.ColumnInfo) bool {
	if col.GetType() != newCol.GetType() {
		return true
	}
	if !mysql.IsIntegerType(col.GetType()) && col.GetFlen() != newCol.GetFlen() {
		return true
	}
	if col.GetDecimal() != newCol.GetDecimal() {
		return true
	}
	oldElems := col.GetElems()
	newElems := newCol.GetElems()
	if len(oldElems) != len(newElems) {
		return true
	}
	for i, oldElem := range oldElems {
		if oldElem != newElems[i] {
			return true
		}
	}
	return false
}

func isIntegerTypeWidening(col, newCol *model.ColumnInfo) bool {
	return mysql.IsIntegerType(col.GetType()) &&
		mysql.IsIntegerType(newCol.GetType()) &&
		mysql.DefaultLengthOfMysqlTypes[newCol.GetType()] > mysql.DefaultLengthOfMysqlTypes[col.GetType()]
}

func isStringLengthExtension(col, newCol *model.ColumnInfo) bool {
	oldTp := col.GetType()
	newTp := newCol.GetType()
	switch {
	case oldTp == mysql.TypeString && newTp == mysql.TypeString:
		if types.IsBinaryStr(&col.FieldType) || types.IsBinaryStr(&newCol.FieldType) {
			return false
		}
	case oldTp == newTp && (oldTp == mysql.TypeVarchar || oldTp == mysql.TypeVarString):
	default:
		return false
	}
	return newCol.GetFlen() > col.GetFlen()
}

func isTimeFspExtended(col, newCol *model.ColumnInfo) bool {
	if col.GetType() != newCol.GetType() {
		return false
	}
	if col.GetType() != mysql.TypeDuration &&
		col.GetType() != mysql.TypeDatetime {
		return false
	}
	return newCol.GetDecimal() > col.GetDecimal()
}

func isEnumSetTailAppend(col, newCol *model.ColumnInfo) bool {
	switch col.GetType() {
	case mysql.TypeEnum, mysql.TypeSet:
		return col.GetType() == newCol.GetType() &&
			!IsElemsChangedToModifyColumn(col.GetElems(), newCol.GetElems())
	default:
		return false
	}
}

func partitionTypeChangeNotAllowedErr() error {
	return dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("can't change the partitioning column, since it would require reorganize all partitions")
}

var colStateOrd = map[model.SchemaState]int{
	model.StateNone:                 0,
	model.StateDeleteOnly:           1,
	model.StateDeleteReorganization: 2,
	model.StateWriteOnly:            3,
	model.StateWriteReorganization:  4,
	model.StatePublic:               5,
}

func checkTableInfo(tblInfo *model.TableInfo) {
	if !intest.InTest {
		return
	}

	// Check columns' order by state.
	minState := model.StatePublic
	for _, col := range tblInfo.Columns {
		if colStateOrd[col.State] < colStateOrd[minState] {
			minState = col.State
		} else if colStateOrd[col.State] > colStateOrd[minState] {
			intest.Assert(false, fmt.Sprintf("column %s state %s is not in order, expect at least %s", col.Name, col.State, minState))
		}
		if col.ChangeStateInfo != nil {
			offset := col.ChangeStateInfo.DependencyColumnOffset
			intest.Assert(offset >= 0 && offset < len(tblInfo.Columns))
			depCol := tblInfo.Columns[offset]
			switch {
			case col.IsChanging():
				name := col.GetChangingOriginName()
				intest.Assert(name == depCol.Name.O, "%s != %s", name, depCol.Name.O)
			case depCol.IsRemoving():
				name := depCol.GetRemovingOriginName()
				intest.Assert(name == col.Name.O, "%s != %s", name, col.Name.O)
			}
		}
	}

	// Check index names' uniqueness.
	allNames := make(map[string]struct{})
	for _, idx := range tblInfo.Indices {
		_, exists := allNames[idx.Name.O]
		intest.Assert(!exists, "duplicate index name %s", idx.Name.O)
		allNames[idx.Name.O] = struct{}{}
	}
}

// GetModifiableColumnJob returns a DDL job of model.ActionModifyColumn.
func GetModifiableColumnJob(
	ctx context.Context,
	sctx sessionctx.Context,
	is infoschema.InfoSchema, // WARN: is maybe nil here.
	ident ast.Ident,
	originalColName ast.CIStr,
	schema *model.DBInfo,
	t table.Table,
	spec *ast.AlterTableSpec,
) (*JobWrapper, error) {
	return resolveModifyColumnJob(ctx, sctx, is, ident, originalColName, schema, t, spec, false)
}

// resolveModifyColumnJob resolves the new column definition of spec and builds its job. multi is
// whether spec is one of several in the statement. Another spec can then drop a foreign key of this
// table or change the other column of a self-referencing one, so submitMultiSchemaChange checks the
// collations of these foreign keys after all specs are collected.
func resolveModifyColumnJob(
	ctx context.Context,
	sctx sessionctx.Context,
	is infoschema.InfoSchema, // WARN: is maybe nil here.
	ident ast.Ident,
	originalColName ast.CIStr,
	schema *model.DBInfo,
	t table.Table,
	spec *ast.AlterTableSpec,
	multi bool,
) (*JobWrapper, error) {
	var err error
	specNewColumn := spec.NewColumns[0]

	col := table.FindCol(t.Cols(), originalColName.L)
	if col == nil {
		return nil, infoschema.ErrColumnNotExists.GenWithStackByArgs(originalColName, ident.Name)
	}
	newColName := specNewColumn.Name.Name
	if newColName.L == model.ExtraHandleName.L {
		return nil, dbterror.ErrWrongColumnName.GenWithStackByArgs(newColName.L)
	}

	// If we want to rename the column name, we need to check whether it already exists.
	if newColName.L != originalColName.L {
		c := table.FindCol(t.Cols(), newColName.L)
		if c != nil {
			return nil, infoschema.ErrColumnExists.GenWithStackByArgs(newColName)
		}

		// And also check the generated columns dependency, if some generated columns
		// depend on this column, we can't rename the column name.
		if err := checkModifyColumnWithGeneratedColumnsConstraint(t.Cols(), originalColName); err != nil {
			return nil, errors.Trace(err)
		}
	}

	// Constraints in the new column means adding new constraints. Errors should thrown,
	// which will be done by `processColumnOptions` later.
	if specNewColumn.Tp == nil {
		// Make sure the column definition is simple field type.
		return nil, errors.Trace(dbterror.ErrUnsupportedModifyColumn)
	}

	if err = checkColumnAttributes(specNewColumn.Name.OrigColName(), specNewColumn.Tp); err != nil {
		return nil, errors.Trace(err)
	}

	newCol := table.ToColumn(&model.ColumnInfo{
		ID: col.ID,
		// We use this PR(https://github.com/pingcap/tidb/pull/6274) as the dividing line to define whether it is a new version or an old version TiDB.
		// The old version TiDB initializes the column's offset and state here.
		// The new version TiDB doesn't initialize the column's offset and state, and it will do the initialization in run DDL function.
		// When we do the rolling upgrade the following may happen:
		// a new version TiDB builds the DDL job that doesn't be set the column's offset and state,
		// and the old version TiDB is the DDL owner, it doesn't get offset and state from the store. Then it will encounter errors.
		// So here we set offset and state to support the rolling upgrade.
		Offset:                col.Offset,
		State:                 col.State,
		OriginDefaultValue:    col.OriginDefaultValue,
		OriginDefaultValueBit: col.OriginDefaultValueBit,
		FieldType:             *specNewColumn.Tp,
		Name:                  newColName,
		Version:               col.Version,
	})

	if err = ProcessColumnCharsetAndCollation(NewMetaBuildContextWithSctx(sctx), col, newCol, t.Meta(), specNewColumn, schema); err != nil {
		return nil, err
	}

	// Copy index related options to the new spec.
	indexFlags := col.FieldType.GetFlag() & (mysql.PriKeyFlag | mysql.UniqueKeyFlag | mysql.MultipleKeyFlag)
	newCol.FieldType.AddFlag(indexFlags)
	if mysql.HasPriKeyFlag(col.FieldType.GetFlag()) {
		newCol.FieldType.AddFlag(mysql.NotNullFlag)
		// TODO: If user explicitly set NULL, we should throw error ErrPrimaryCantHaveNull.
	}

	if err = processModifyColumnOptions(sctx, newCol, specNewColumn.Options, col.GeneratedExprString); err != nil {
		return nil, errors.Trace(err)
	}
	if is != nil && !multi {
		newCols := map[string]*model.ColumnInfo{col.Name.L: newCol.ColumnInfo}
		//nolint:forbidigo
		if err = checkFKCollationsAfterAlter(is, schema.Name.L, t.Meta(), newCols, nil, nil, sctx.GetSessionVars().ForeignKeyChecks); err != nil {
			return nil, errors.Trace(err)
		}
	}
	return buildModifyColumnJob(ctx, sctx, is, ident, schema, t, col, newCol, spec)
}

// buildModifyColumnJob validates the resolved column definition and builds its online DDL job.
func buildModifyColumnJob(ctx context.Context, sctx sessionctx.Context, is infoschema.InfoSchema,
	ident ast.Ident, schema *model.DBInfo, t table.Table, col, newCol *table.Column, spec *ast.AlterTableSpec,
) (*JobWrapper, error) {
	var err error
	originalColName := col.Name
	specNewColumn := spec.NewColumns[0]
	err = checkColumnReferencedByPartialCondition(t.Meta(), col.ColumnInfo.Name)
	if err != nil {
		return nil, errors.Trace(err)
	}
	//nolint:forbidigo
	if err = checkModifyColumnWithForeignKeyConstraint(is, schema.Name.L, t.Meta(), col.ColumnInfo, newCol.ColumnInfo, sctx.GetSessionVars().ForeignKeyChecks); err != nil {
		return nil, errors.Trace(err)
	}
	if err = checkGeometryColumn(newCol.ColumnInfo); err != nil {
		return nil, errors.Trace(err)
	}
	if err = checkGeometryModify(col.ColumnInfo, newCol.ColumnInfo); err != nil {
		return nil, errors.Trace(err)
	}
	if is != nil {
		_, masked, err := is.MaskingPolicyByTableColumn(context.Background(), t.Meta().ID, col.ID)
		if err != nil {
			return nil, err
		}
		if masked && isMaskedColumnTypeOrCharsetChanged(col.ColumnInfo, newCol.ColumnInfo) {
			return nil, errors.Trace(dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("masked column type/length/precision/charset/collation change is forbidden"))
		}
	}

	change, err := analyzeModifyColumn(t.Meta(), col.ColumnInfo, newCol.ColumnInfo)
	if err != nil {
		return nil, errors.Trace(err)
	}
	mayNeedChangeColData := change != model.ModifyTypeNoReorg
	if err := validateMaterializedViewBaseModifyColumn(ctx, sctx, is, t, col.ColumnInfo, newCol.ColumnInfo, spec, mayNeedChangeColData); err != nil {
		return nil, errors.Trace(err)
	}
	if mayNeedChangeColData {
		if err = isGeneratedRelatedColumn(t.Meta(), newCol.ColumnInfo, col.ColumnInfo); err != nil {
			return nil, errors.Trace(err)
		}
		if isColumnarIndexColumn(t.Meta(), col.ColumnInfo) {
			return nil, dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("columnar indexes on the column")
		}
		// new col's origin default value be the same as the new default value.
		originDefVal, err := generateOriginDefaultValue(newCol.ColumnInfo, sctx, false)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if err = newCol.ColumnInfo.SetOriginDefaultValue(originDefVal); err != nil {
			return nil, dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("new column set origin default value failed")
		}
	}

	err = preCheckPartitionModifiableColumn(sctx, t, col, newCol)
	if err != nil {
		return nil, err
	}

	// We don't support modifying column from not_auto_increment to auto_increment.
	if !mysql.HasAutoIncrementFlag(col.GetFlag()) && mysql.HasAutoIncrementFlag(newCol.GetFlag()) {
		return nil, dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("can't set auto_increment")
	}
	// Not support auto id with default value.
	if mysql.HasAutoIncrementFlag(newCol.GetFlag()) && newCol.GetDefaultValue() != nil {
		return nil, dbterror.ErrInvalidDefaultValue.GenWithStackByArgs(newCol.Name)
	}
	// Disallow modifying column from auto_increment to not auto_increment if the session variable `AllowRemoveAutoInc` is false.
	//nolint:forbidigo
	if !sctx.GetSessionVars().AllowRemoveAutoInc && mysql.HasAutoIncrementFlag(col.GetFlag()) && !mysql.HasAutoIncrementFlag(newCol.GetFlag()) {
		return nil, dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("can't remove auto_increment without @@tidb_allow_remove_auto_inc enabled")
	}

	// We support modifying the type definitions of 'null' to 'not null' now.
	if !mysql.HasNotNullFlag(col.GetFlag()) && mysql.HasNotNullFlag(newCol.GetFlag()) {
		if err = checkForNullValue(ctx, sctx, true, ident.Schema, ident.Name, newCol.ColumnInfo, col.ColumnInfo); err != nil {
			return nil, errors.Trace(err)
		}
	}

	if err = checkColumnWithIndexConstraint(t.Meta(), col.ColumnInfo, newCol.ColumnInfo); err != nil {
		return nil, err
	}

	// As same with MySQL, we don't support modifying the stored status for generated columns.
	if err = checkModifyGeneratedColumn(sctx, schema.Name, t, col, newCol, specNewColumn, spec.Position); err != nil {
		return nil, errors.Trace(err)
	}
	if errG := checkModifyColumnWithGeneratedColumnsConstraint(t.Cols(), originalColName); errG != nil {
		// According to issue https://github.com/pingcap/tidb/issues/24321,
		// changing the type of a column involving generating a column is prohibited.
		return nil, dbterror.ErrUnsupportedOnGeneratedColumn.GenWithStackByArgs(errG.Error())
	}

	if t.Meta().TTLInfo != nil {
		// the column referenced by TTL should be a time type
		if t.Meta().TTLInfo.ColumnName.L == originalColName.L && !types.IsTypeTime(newCol.ColumnInfo.FieldType.GetType()) {
			return nil, errors.Trace(dbterror.ErrUnsupportedColumnInTTLConfig.GenWithStackByArgs(newCol.ColumnInfo.Name.O))
		}
	}

	var newAutoRandBits uint64
	if newAutoRandBits, err = checkAutoRandom(t.Meta(), col, specNewColumn); err != nil {
		return nil, errors.Trace(err)
	}

	txn, err := sctx.Txn(true)
	if err != nil {
		return nil, errors.Trace(err)
	}
	bdrRole, err := meta.NewMutator(txn).GetBDRRole()
	if err != nil {
		return nil, errors.Trace(err)
	}
	if bdr.IsModifyColumnDenied(ast.BDRRole(bdrRole), newCol.FieldType, col.FieldType, specNewColumn.Options) &&
		!filter.IsSystemSchema(schema.Name.L) {
		return nil, dbterror.ErrBDRRestrictedDDL.FastGenByArgs(bdrRole)
	}

	// Earlier DDLs can change the source type before this job runs. Reserve
	// reorg scheduling and settings; execution selects the actual conversion.
	job := &model.Job{
		Version:        model.GetJobVerInUse(),
		SchemaID:       schema.ID,
		TableID:        t.Meta().ID,
		SchemaName:     schema.Name.L,
		TableName:      t.Meta().Name.L,
		Type:           model.ActionModifyColumn,
		BinlogInfo:     &model.HistoryInfo{},
		NeedReorg:      true,
		CDCWriteSource: sctx.GetSessionVars().CDCWriteSource,
		SQLMode:        sctx.GetSessionVars().SQLMode,
		SessionVars:    make(map[string]string),
	}
	if involving := buildInvolvingSchemaInfoForMaterializedViewBaseModifyColumn(is, schema, t.Meta()); len(involving) > 0 {
		job.InvolvingSchemaInfo = involving
	}
	err = initJobReorgMetaFromVariables(ctx, job, t, sctx)
	if err != nil {
		return nil, errors.Trace(err)
	}

	args := &model.ModifyColumnArgs{
		Column:        newCol.ColumnInfo,
		OldColumnName: originalColName,
		Position:      spec.Position,
		NewShardBits:  newAutoRandBits,
	}
	return NewJobWrapperWithArgs(job, args, false), nil
}

func buildInvolvingSchemaInfoForMaterializedViewBaseModifyColumn(
	is infoschema.InfoSchema,
	schema *model.DBInfo,
	baseTblInfo *model.TableInfo,
) []model.InvolvingSchemaInfo {
	if is == nil || baseTblInfo == nil || schema == nil {
		return nil
	}
	baseInfo := baseTblInfo.MaterializedViewBase
	if baseInfo == nil || (baseInfo.MLogID == 0 && len(baseInfo.MViewIDs) == 0) {
		return nil
	}

	involving := make([]model.InvolvingSchemaInfo, 0, 2+len(baseInfo.MViewIDs))
	seen := make(map[string]struct{}, 2+len(baseInfo.MViewIDs))
	addTable := func(dbName, tableName string) bool {
		if dbName == "" || tableName == "" {
			return false
		}
		key := dbName + "\x00" + tableName
		if _, ok := seen[key]; ok {
			return false
		}
		seen[key] = struct{}{}
		involving = append(involving, model.InvolvingSchemaInfo{Database: dbName, Table: tableName})
		return true
	}

	var addDependencies func(string, *model.TableInfo)
	addDependencies = func(dbName string, info *model.TableInfo) {
		if !addTable(dbName, info.Name.L) || info.MaterializedViewBase == nil {
			return
		}
		baseInfo := info.MaterializedViewBase
		if baseInfo.MLogID != 0 {
			if mlogMeta, ok := is.TableInfoByID(baseInfo.MLogID); ok {
				if mlogDB, ok := infoschema.SchemaByTable(is, mlogMeta); ok {
					addTable(mlogDB.Name.L, mlogMeta.Name.L)
				}
			}
		}
		for _, mviewID := range baseInfo.MViewIDs {
			mviewMeta, ok := is.TableInfoByID(mviewID)
			if !ok {
				continue
			}
			mviewDB, ok := infoschema.SchemaByTable(is, mviewMeta)
			if ok {
				addDependencies(mviewDB.Name.L, mviewMeta)
			}
		}
	}
	addDependencies(schema.Name.L, baseTblInfo)
	return involving
}

func validateMaterializedViewBaseModifyColumn(
	ctx context.Context,
	sctx sessionctx.Context,
	is infoschema.InfoSchema,
	baseTbl table.Table,
	oldCol *model.ColumnInfo,
	newCol *model.ColumnInfo,
	spec *ast.AlterTableSpec,
	mayNeedChangeColData bool,
) error {
	if is == nil || baseTbl == nil || baseTbl.Meta().MaterializedViewBase == nil {
		return nil
	}
	baseInfo := baseTbl.Meta().MaterializedViewBase
	hasDependentMV := len(baseInfo.MViewIDs) > 0
	hasMLog := baseInfo.MLogID != 0
	if !hasDependentMV && !hasMLog || isColumnCommentOnlyChange(oldCol, newCol) {
		return nil
	}
	op := "ALTER TABLE"
	if spec.Tp == ast.AlterTableModifyColumn {
		op = "MODIFY COLUMN"
	} else if spec.Tp == ast.AlterTableChangeColumn {
		op = "CHANGE COLUMN"
	}
	var mlogTableInfo *model.TableInfo
	tracked := false
	if hasMLog {
		mlogTable, ok := is.TableByID(ctx, baseInfo.MLogID)
		if !ok {
			return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("modify column: materialized view log table not found")
		}
		mlogTableInfo = mlogTable.Meta()
		if err := validateMaterializedViewLogInfoForModifyColumn(baseTbl.Meta(), mlogTableInfo); err != nil {
			return err
		}
		var err error
		_, tracked, err = trackedMaterializedViewLogColumnForModifyColumn(mlogTableInfo, oldCol.Name.L)
		if err != nil {
			return err
		}
	}
	if oldCol.Name.L != newCol.Name.L {
		if hasDependentMV || tracked {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("CHANGE COLUMN on base table with materialized view dependencies does not support renaming")
		}
		return nil
	}
	if tracked && isNullToNotNullChange(oldCol, newCol) {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(
			fmt.Sprintf("%s on base table with materialized view log does not support changing tracked columns from NULL to NOT NULL", op),
		)
	}
	if mayNeedChangeColData {
		if hasDependentMV {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(
				fmt.Sprintf("%s on base table with materialized view dependencies only supports no-reorg compatible type changes", op),
			)
		}
		if tracked {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(
				fmt.Sprintf("%s on base table with materialized view log only supports no-reorg compatible type changes for tracked columns", op),
			)
		}
		return nil
	}
	_, err := buildMaterializedViewRelatedTableInfoForModifyColumn(ctx, sctx, is, nil, op, baseTbl.Meta(), oldCol, newCol)
	return err
}

// ProcessColumnCharsetAndCollation process column charset and collation
func ProcessColumnCharsetAndCollation(ctx *metabuild.Context, col *table.Column, newCol *table.Column, meta *model.TableInfo, specNewColumn *ast.ColumnDef, schema *model.DBInfo) error {
	var chs, coll string
	var err error
	// TODO: Remove it when all table versions are greater than or equal to TableInfoVersion1.
	// If newCol's charset is empty and the table's version less than TableInfoVersion1,
	// we will not modify the charset of the column. This behavior is not compatible with MySQL.
	if len(newCol.FieldType.GetCharset()) == 0 && meta.Version < model.TableInfoVersion1 {
		chs = col.FieldType.GetCharset()
		coll = col.FieldType.GetCollate()
	} else {
		chs, coll, err = getCharsetAndCollateInColumnDef(specNewColumn, ctx.GetDefaultCollationForUTF8MB4())
		if err != nil {
			return errors.Trace(err)
		}
		chs, coll, err = ResolveCharsetCollation([]ast.CharsetOpt{
			{Chs: chs, Col: coll},
			{Chs: meta.Charset, Col: meta.Collate},
			{Chs: schema.Charset, Col: schema.Collate},
		}, ctx.GetDefaultCollationForUTF8MB4())
		chs, coll = OverwriteCollationWithBinaryFlag(specNewColumn, chs, coll, ctx.GetDefaultCollationForUTF8MB4())
		if err != nil {
			return errors.Trace(err)
		}
	}

	if err = setCharsetCollationFlenDecimal(ctx, &newCol.FieldType, newCol.Name.O, chs, coll); err != nil {
		return errors.Trace(err)
	}
	decodeEnumSetBinaryLiteralToUTF8(&newCol.FieldType, chs)
	return nil
}

func getReplacedColumns(tbInfo *model.TableInfo, oldCol, newCol *model.ColumnInfo) []*model.ColumnInfo {
	columns := make([]*model.ColumnInfo, 0, len(tbInfo.Columns))
	columns = append(columns, tbInfo.Columns...)
	// Replace old column with new column.
	for i, col := range columns {
		if col.Name.L != oldCol.Name.L {
			continue
		}
		columns[i] = newCol.Clone()
		columns[i].Name = oldCol.Name
		return columns
	}

	return columns
}

// checkColumnWithIndexConstraint is used to check the related index constraint of the modified column.
// Index has a max-prefix-length constraint. eg: a varchar(100), index idx(a), modifying column a to a varchar(4000)
// will cause index idx to break the max-prefix-length constraint.
func checkColumnWithIndexConstraint(tbInfo *model.TableInfo, originalCol, newCol *model.ColumnInfo) error {
	columns := getReplacedColumns(tbInfo, originalCol, newCol)

	pkIndex := tables.FindPrimaryIndex(tbInfo)

	checkOneIndex := func(indexInfo *model.IndexInfo) (err error) {
		var modified bool
		for _, col := range indexInfo.Columns {
			if col.Name.L == originalCol.Name.L {
				modified = true
				break
			}
		}
		if !modified {
			return
		}
		typeChanged := !originalCol.FieldType.Equal(&newCol.FieldType)
		err = checkIndexInModifiableColumns(columns, indexInfo, typeChanged)
		if err != nil {
			return
		}
		err = checkIndexPrefixLength(columns, indexInfo.Columns, indexInfo.GetColumnarIndexType())
		return
	}

	// Check primary key first.
	var err error

	if pkIndex != nil {
		err = checkOneIndex(pkIndex)
		if err != nil {
			return err
		}
	}

	// Check secondary indexes.
	for _, indexInfo := range tbInfo.Indices {
		if indexInfo.Primary {
			continue
		}
		// the second param should always be set to true, check index length only if it was modified
		// checkOneIndex needs one param only.
		err = checkOneIndex(indexInfo)
		if err != nil {
			return err
		}
	}
	return nil
}

func checkIndexInModifiableColumns(columns []*model.ColumnInfo, idxInfo *model.IndexInfo, typeChanged bool) error {
	indexType := idxInfo.GetColumnarIndexType()
	for _, ic := range idxInfo.Columns {
		col := model.FindColumnInfo(columns, ic.Name.L)
		if col == nil {
			return dbterror.ErrKeyColumnDoesNotExits.GenWithStack("column does not exist: %s", ic.Name)
		}

		if indexType == model.ColumnarIndexTypeFulltext && typeChanged {
			for _, field := range idxInfo.FullTextInfo.IndexFieldsForColumn(col.ID) {
				if err := checkFullTextParserColumnType(col, field.IndexFieldOption.AnalyzerType); err != nil {
					return err
				}
			}
		}
		if indexType != model.ColumnarIndexTypeNA {
			continue
		}

		prefixLength := types.UnspecifiedLength
		if types.IsTypePrefixable(col.FieldType.GetType()) && col.FieldType.GetFlen() > ic.Length {
			// When the index column is changed, prefix length is only valid
			// if the type is still prefixable and larger than old prefix length.
			prefixLength = ic.Length
		}
		if err := checkIndexColumn(col, prefixLength, false); err != nil {
			return err
		}
	}
	return nil
}

// checkGeometryModify allows MODIFY and CHANGE COLUMN on a geometry column, or to one,
// only if the type, subtype and SRID attribute stay, so stored values are never rewritten.
func checkGeometryModify(from, to *model.ColumnInfo) error {
	if from.GetType() != mysql.TypeGeometry && to.GetType() != mysql.TypeGeometry {
		return nil
	}
	if from.GetType() != to.GetType() {
		return dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("can't convert a column to or from a geometry type")
	}
	if from.FieldType.GetGeometryType() != to.FieldType.GetGeometryType() ||
		from.HasSRID != to.HasSRID || from.SRID != to.SRID {
		return dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("a geometry column can only change its name, comment, position, nullability and default")
	}
	return nil
}

func isMaskedColumnTypeOrCharsetChanged(oldCol, newCol *model.ColumnInfo) bool {
	if oldCol == nil || newCol == nil {
		return false
	}
	if oldCol.GetType() != newCol.GetType() {
		return true
	}
	if oldCol.GetFlen() != newCol.GetFlen() {
		return true
	}
	// The owner may read mixed-case names from stored metadata.
	return oldCol.GetDecimal() != newCol.GetDecimal() ||
		!strings.EqualFold(oldCol.GetCharset(), newCol.GetCharset()) ||
		!strings.EqualFold(oldCol.GetCollate(), newCol.GetCollate())
}

// ProcessModifyColumnOptions processes column options.
// Exported for tiflow.
func ProcessModifyColumnOptions(ctx sessionctx.Context, col *table.Column, options []*ast.ColumnOption) error {
	return processModifyColumnOptions(ctx, col, options, "")
}

func processModifyColumnOptions(ctx sessionctx.Context, col *table.Column, options []*ast.ColumnOption, originalExpr string) error {
	var sb strings.Builder
	restoreFlags := format.RestoreStringSingleQuotes | format.RestoreKeyWordLowercase | format.RestoreNameBackQuotes |
		format.RestoreSpacesAroundBinaryOperation | format.RestoreWithoutSchemaName | format.RestoreWithoutTableName
	restoreCtx := format.NewRestoreCtx(restoreFlags, &sb)

	var hasDefaultValue, setOnUpdateNow bool
	var err error
	var hasNullFlag bool
	for _, opt := range options {
		switch opt.Tp {
		case ast.ColumnOptionDefaultValue:
			hasDefaultValue, err = SetDefaultValue(ctx.GetExprCtx(), col, opt)
			if err != nil {
				return errors.Trace(err)
			}
		case ast.ColumnOptionComment:
			err := setColumnComment(ctx.GetExprCtx(), col, opt)
			if err != nil {
				return errors.Trace(err)
			}
		case ast.ColumnOptionNotNull:
			col.AddFlag(mysql.NotNullFlag)
		case ast.ColumnOptionNull:
			hasNullFlag = true
			col.DelFlag(mysql.NotNullFlag)
		case ast.ColumnOptionAutoIncrement:
			col.AddFlag(mysql.AutoIncrementFlag)
		case ast.ColumnOptionPrimaryKey:
			return errors.Trace(dbterror.ErrUnsupportedModifyColumn.GenWithStack("can't change column constraint (PRIMARY KEY)"))
		case ast.ColumnOptionUniqKey:
			return errors.Trace(dbterror.ErrUnsupportedModifyColumn.GenWithStack("can't change column constraint (UNIQUE KEY)"))
		case ast.ColumnOptionOnUpdate:
			// TODO: Support other time functions.
			if !(col.GetType() == mysql.TypeTimestamp || col.GetType() == mysql.TypeDatetime) {
				return dbterror.ErrInvalidOnUpdate.GenWithStackByArgs(col.Name)
			}
			if !expression.IsValidCurrentTimestampExpr(opt.Expr, &col.FieldType) {
				return dbterror.ErrInvalidOnUpdate.GenWithStackByArgs(col.Name)
			}
			col.AddFlag(mysql.OnUpdateNowFlag)
			setOnUpdateNow = true
		case ast.ColumnOptionGenerated:
			normalizedExpr := opt.Expr
			sb.Reset()
			err = normalizedExpr.Restore(restoreCtx)
			if err != nil {
				return errors.Trace(err)
			}
			// An unchanged legacy definition must retain its omitted WEEK modes.
			// Capturing the current session's mode could change existing row/index
			// values and make the stored/indexed expression-change checks reject it.
			if sb.String() != originalExpr {
				normalizedExpr, err = normalizeGeneratedColumnWeekMode(ctx.GetExprCtx().GetEvalCtx(), opt.Expr)
				if err != nil {
					return errors.Trace(err)
				}
				sb.Reset()
				if err = normalizedExpr.Restore(restoreCtx); err != nil {
					return errors.Trace(err)
				}
			}
			col.GeneratedExprString = sb.String()
			col.GeneratedStored = opt.Stored
			col.Dependences = make(map[string]struct{})
			// Only used by checkModifyGeneratedColumn, there is no need to set a ctor for it.
			col.GeneratedExpr = table.NewClonableExprNode(nil, normalizedExpr)
			for _, colName := range FindColumnNamesInExpr(normalizedExpr) {
				col.Dependences[colName.Name.L] = struct{}{}
			}
		case ast.ColumnOptionCollate:
			col.SetCollate(opt.StrValue)
		case ast.ColumnOptionReference:
			return errors.Trace(dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("can't modify with references"))
		case ast.ColumnOptionFulltext:
			return errors.Trace(dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("can't modify with full text"))
		case ast.ColumnOptionCheck:
			return errors.Trace(dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("can't modify with check"))
		case ast.ColumnOptionSRID:
			if col.GetType() != mysql.TypeGeometry {
				return errors.Trace(dbterror.ErrWrongUsage.GenWithStackByArgs("SRID", "non-geometry column"))
			}
			// The last SRID wins, as in MySQL.
			col.HasSRID = true
			col.SRID = opt.SRID
		// Ignore ColumnOptionAutoRandom. It will be handled later.
		case ast.ColumnOptionAutoRandom:
		default:
			return errors.Trace(dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs(fmt.Sprintf("unknown column option type: %d", opt.Tp)))
		}
	}

	if err = processAndCheckDefaultValueAndColumn(ctx.GetExprCtx(), col, nil, hasDefaultValue, setOnUpdateNow, hasNullFlag); err != nil {
		return errors.Trace(err)
	}

	return nil
}

func checkAutoRandom(tableInfo *model.TableInfo, originCol *table.Column, specNewColumn *ast.ColumnDef) (uint64, error) {
	var oldShardBits, oldRangeBits uint64
	if isClusteredPKColumn(originCol, tableInfo) {
		oldShardBits = tableInfo.AutoRandomBits
		oldRangeBits = tableInfo.AutoRandomRangeBits
	}
	newShardBits, newRangeBits, err := extractAutoRandomBitsFromColDef(specNewColumn)
	if err != nil {
		return 0, errors.Trace(err)
	}
	switch {
	case oldShardBits == newShardBits:
	case oldShardBits < newShardBits:
		addingAutoRandom := oldShardBits == 0
		if addingAutoRandom {
			convFromAutoInc := mysql.HasAutoIncrementFlag(originCol.GetFlag()) && originCol.IsPKHandleColumn(tableInfo)
			if !convFromAutoInc {
				return 0, dbterror.ErrInvalidAutoRandom.GenWithStackByArgs(autoid.AutoRandomAlterChangeFromAutoInc)
			}
		}
		if autoid.AutoRandomShardBitsMax < newShardBits {
			errMsg := fmt.Sprintf(autoid.AutoRandomOverflowErrMsg,
				autoid.AutoRandomShardBitsMax, newShardBits, specNewColumn.Name.Name.O)
			return 0, dbterror.ErrInvalidAutoRandom.GenWithStackByArgs(errMsg)
		}
		// increasing auto_random shard bits is allowed.
	case oldShardBits > newShardBits:
		if newShardBits == 0 {
			return 0, dbterror.ErrInvalidAutoRandom.GenWithStackByArgs(autoid.AutoRandomAlterErrMsg)
		}
		return 0, dbterror.ErrInvalidAutoRandom.GenWithStackByArgs(autoid.AutoRandomDecreaseBitErrMsg)
	}

	modifyingAutoRandCol := oldShardBits > 0 || newShardBits > 0
	if modifyingAutoRandCol {
		// Disallow changing the column field type.
		if originCol.GetType() != specNewColumn.Tp.GetType() {
			return 0, dbterror.ErrInvalidAutoRandom.GenWithStackByArgs(autoid.AutoRandomModifyColTypeErrMsg)
		}
		if originCol.GetType() != mysql.TypeLonglong {
			return 0, dbterror.ErrInvalidAutoRandom.GenWithStackByArgs(fmt.Sprintf(autoid.AutoRandomOnNonBigIntColumn, types.TypeStr(originCol.GetType())))
		}
		// Disallow changing from auto_random to auto_increment column.
		if containsColumnOption(specNewColumn, ast.ColumnOptionAutoIncrement) {
			return 0, dbterror.ErrInvalidAutoRandom.GenWithStackByArgs(autoid.AutoRandomIncompatibleWithAutoIncErrMsg)
		}
		// Disallow specifying a default value on auto_random column.
		if containsColumnOption(specNewColumn, ast.ColumnOptionDefaultValue) {
			return 0, dbterror.ErrInvalidAutoRandom.GenWithStackByArgs(autoid.AutoRandomIncompatibleWithDefaultValueErrMsg)
		}
	}
	if rangeBitsIsChanged(oldRangeBits, newRangeBits) {
		return 0, dbterror.ErrInvalidAutoRandom.FastGenByArgs(autoid.AutoRandomUnsupportedAlterRangeBits)
	}
	return newShardBits, nil
}

func isClusteredPKColumn(col *table.Column, tblInfo *model.TableInfo) bool {
	switch {
	case tblInfo.PKIsHandle:
		return mysql.HasPriKeyFlag(col.GetFlag())
	case tblInfo.IsCommonHandle:
		pk := tables.FindPrimaryIndex(tblInfo)
		for _, c := range pk.Columns {
			if c.Name.L == col.Name.L {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func rangeBitsIsChanged(oldBits, newBits uint64) bool {
	if oldBits == 0 {
		oldBits = autoid.AutoRandomRangeBitsDefault
	}
	if newBits == 0 {
		newBits = autoid.AutoRandomRangeBitsDefault
	}
	return oldBits != newBits
}
