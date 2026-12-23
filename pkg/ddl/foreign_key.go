// Copyright 2016 PingCAP, Inc.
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
	"slices"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl/notifier"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
)

func (w *worker) onCreateForeignKey(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	schemaID := job.SchemaID
	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, schemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}

	args, err := model.GetAddForeignKeyArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	fkInfo, fkCheck := args.FkInfo, args.FkCheck

	if job.IsRollingback() {
		return dropForeignKey(jobCtx, job, tblInfo, fkInfo.Name)
	}
	// Resolve by name again on the owner. Submission may predate a parent recreation.
	v := newFKValidator(jobCtx.infoCache.GetLatest(), job)
	parent, err := v.parentForAddFK(tblInfo.ID, fkInfo)
	if err != nil {
		return ver, err
	}
	if parent.tblInfo != nil && !slices.ContainsFunc(jobCtx.fkParents, func(p schemaIDAndTableInfo) bool {
		return p.tblInfo.ID == parent.tblInfo.ID
	}) {
		jobCtx.fkParents = append(jobCtx.fkParents, parent)
		if jobCtx.multiSchemaDiff != nil {
			SetSchemaDiffForMultiInfos(jobCtx.multiSchemaDiff, parent)
		}
	}
	switch job.SchemaState {
	case model.StateNone:
		if err = checkFKDupName(tblInfo, fkInfo.Name); err != nil {
			return ver, v.fail(err)
		}
		if err = v.validateEdge(job.SchemaName, tblInfo, fkInfo, fkCheck); err != nil {
			return ver, err
		}
		req := fkIndexReq{
			publicOnly:      true,
			allowWriteReorg: job.MultiSchemaInfo != nil,
		}
		if vardef.EnableForeignKey.Load() && !hasSupportingIndex(tblInfo, tblInfo.Indices, fkInfo.Cols, req) {
			return ver, v.fail(errors.Errorf(
				"Failed to add the foreign key constraint. Missing index for '%s' foreign key columns in the table '%s'",
				fkInfo.Name, tblInfo.Name,
			))
		}
		fkInfo.State = model.StateWriteOnly
		fkInfo.ID = allocateFKIndexID(tblInfo)
		tblInfo.ForeignKeys = append(tblInfo.ForeignKeys, fkInfo)
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.SchemaState = model.StateWriteOnly
		return ver, nil
	case model.StateWriteOnly:
		delayForAsyncCommit()
		err = checkForeignKeyConstrain(jobCtx.stepCtx, w, job.SchemaName, tblInfo.Name.L, fkInfo, fkCheck)
		if err != nil {
			job.State = model.JobStateRollingback
			return ver, err
		}
		failpoint.InjectCall("afterCheckForeignKeyConstrain")
		if err = setForeignKeyState(tblInfo, fkInfo.Name, model.StateWriteReorganization); err != nil {
			return ver, v.fail(err)
		}
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.SchemaState = model.StateWriteReorganization
	case model.StateWriteReorganization:
		if job.MultiSchemaInfo != nil && job.MultiSchemaInfo.Revertible {
			job.MarkNonRevertible()
			return ver, nil
		}
		// Other foreign keys may have been staged since this one was added.
		if err = setForeignKeyState(tblInfo, fkInfo.Name, model.StatePublic); err != nil {
			return ver, v.fail(err)
		}
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		// Finish this job.
		job.SchemaState = model.StatePublic
		job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	default:
		return ver, dbterror.ErrInvalidDDLState.GenWithStack("foreign key", fkInfo.State)
	}
	return ver, nil
}

func onDropForeignKey(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	schemaID := job.SchemaID
	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, schemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}

	args, err := model.GetDropForeignKeyArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	return dropForeignKey(jobCtx, job, tblInfo, args.FkName)
}

func dropForeignKey(jobCtx *jobContext, job *model.Job, tblInfo *model.TableInfo, fkName ast.CIStr) (ver int64, err error) {
	fkInfo := model.FindFKInfoByName(tblInfo.ForeignKeys, fkName.L)
	if fkInfo == nil {
		job.State = model.JobStateCancelled
		return ver, infoschema.ErrForeignKeyNotExists.GenWithStackByArgs(fkName)
	}
	if job.MultiSchemaInfo != nil && !job.IsRollingback() && job.MultiSchemaInfo.Revertible {
		job.MarkNonRevertible()
		return ver, nil
	}
	nfks := tblInfo.ForeignKeys[:0]
	for _, fk := range tblInfo.ForeignKeys {
		if fk.Name.L != fkName.L {
			nfks = append(nfks, fk)
		}
	}
	tblInfo.ForeignKeys = nfks
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	// Finish this job.
	if job.IsRollingback() {
		job.FinishTableJob(model.JobStateRollbackDone, model.StateNone, ver, tblInfo)
	} else {
		job.FinishTableJob(model.JobStateDone, model.StateNone, ver, tblInfo)
	}
	job.SchemaState = model.StateNone
	return ver, err
}

func allocateFKIndexID(tblInfo *model.TableInfo) int64 {
	tblInfo.MaxForeignKeyID++
	return tblInfo.MaxForeignKeyID
}

func checkForeignKeyConstrain(
	ctx context.Context,
	w *worker,
	schema, table string,
	fkInfo *model.FKInfo,
	fkCheck bool,
) error {
	if !fkCheck {
		return nil
	}
	sctx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer func() {
		w.sessPool.Put(sctx)
	}()

	var buf strings.Builder
	buf.WriteString("select 1 from %n.%n as c where ")
	paramsList := make([]any, 0, 4+len(fkInfo.Cols)*3)
	paramsList = append(paramsList, schema, table)
	for i, col := range fkInfo.Cols {
		if i == 0 {
			buf.WriteString("c.%n is not null")
			paramsList = append(paramsList, col.L)
		} else {
			buf.WriteString(" and c.%n is not null")
			paramsList = append(paramsList, col.L)
		}
	}
	// Use a correlated NOT EXISTS anti-join instead of NOT IN. If the referenced
	// key contains NULL, NOT IN can evaluate to UNKNOWN for an orphan child row,
	// so the child row would not be reported as a constraint violation.
	buf.WriteString(" and not exists (select 1 from %n.%n as r where ")
	paramsList = append(paramsList, fkInfo.RefSchema.L, fkInfo.RefTable.L)
	for i, refCol := range fkInfo.RefCols {
		if i > 0 {
			buf.WriteString(" and ")
		}
		buf.WriteString("r.%n = c.%n")
		paramsList = append(paramsList, refCol.L, fkInfo.Cols[i].L)
	}
	buf.WriteString(") limit 1")
	rows, _, err := sctx.GetRestrictedSQLExecutor().ExecRestrictedSQL(
		ctx,
		[]sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession},
		buf.String(),
		paramsList...,
	)
	if err != nil {
		return errors.Trace(err)
	}
	rowCount := len(rows)
	if rowCount != 0 {
		return dbterror.ErrNoReferencedRow2.GenWithStackByArgs(fkInfo.String(schema, table))
	}
	return nil
}

func (w *worker) createTableWithForeignKeys(
	jobCtx *jobContext, job *model.Job, args *model.CreateTableArgs,
) (ver int64, err error) {
	tbInfo := args.TableInfo
	switch tbInfo.State {
	case model.StateNone, model.StatePublic:
		// create table in non-public or public state. The function `createTable` will always reset
		// the `tbInfo.State` with `model.StateNone`, so it's fine to just call the `createTable` with
		// public state.
		// when `br` restores table, the state of `tbInfo` will be public.
		tbInfo, err = createTable(w, jobCtx, job, &asAutoIDRequirement{
			store:     w.store,
			autoidCli: w.autoidCli,
		}, args)
		if err != nil {
			return ver, errors.Trace(err)
		}
		tbInfo.State = model.StateDeleteOnly
		ver, err = updateVersionAndTableInfo(jobCtx, job, tbInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.SchemaState = model.StateDeleteOnly
	// The `tblInfo.State` should be transformed from `None/Public` to `DeleteOnly`. In the `DeleteOnly` state, the table cannot be used explicitly
	// in any SQL statement, but if this table has a `ON DELETE CASCADE` or `ON UPDATE CASCADE`, it'll still be deleted/updated automatically to keep
	// consistency.
	//
	// This branch handles both `StateDeleteOnly` and `StateWriteOnly` to avoid compatibility issues. If the TiDB is upgraded from an old version,
	// there may be a DDL job in the `StateWriteOnly` state. Now, we handle it in the same way as the `StateDeleteOnly` state. When we believe it's
	// impossible to upgrade from a too old version to the current version, we can remove the `StateWriteOnly` branch.
	case model.StateDeleteOnly, model.StateWriteOnly:
		tbInfo.State = model.StatePublic
		ver, err = updateVersionAndTableInfo(jobCtx, job, tbInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		createTableEvent := notifier.NewCreateTableEvent(tbInfo)
		err = asyncNotifyEvent(jobCtx, createTableEvent, job, noSubJob, w.sess)
		if err != nil {
			return ver, errors.Trace(err)
		}
		if err := w.registerTTLTableToExternalWorkload(jobCtx.ctx, tbInfo); err != nil {
			return ver, cancelJobOnExternalTTLWorkloadError(job, err)
		}

		job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tbInfo)
		return ver, nil
	default:
		return ver, errors.Trace(dbterror.ErrInvalidDDLJob.GenWithStackByArgs("table", tbInfo.State))
	}
	return ver, errors.Trace(err)
}

func setForeignKeyState(t *model.TableInfo, name ast.CIStr, state model.SchemaState) error {
	fk := model.FindFKInfoByName(t.ForeignKeys, name.L)
	if fk == nil {
		return infoschema.ErrForeignKeyNotExists.GenWithStackByArgs(name)
	}
	fk.State = state
	return nil
}

func mayUpdateForeignKeyChildren(job *model.Job) bool {
	switch job.Type {
	case model.ActionRenameTable, model.ActionRenameTables, model.ActionModifyColumn:
		return true
	case model.ActionMultiSchemaChange:
		if job.MultiSchemaInfo == nil {
			return false
		}
		for _, sub := range job.MultiSchemaInfo.SubJobs {
			if sub.Type == model.ActionModifyColumn {
				return true
			}
		}
	}
	return false
}
