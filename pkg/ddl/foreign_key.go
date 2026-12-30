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
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemactx "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
)

func recordFKParents(jobCtx *jobContext, is infoschemactx.MetaOnlyInfoSchema, childID int64, fks ...*model.FKInfo) error {
	for _, fk := range fks {
		if fk.Version < model.FKVersion1 {
			continue
		}
		parent, err := (fkGraph{is}).parentForAddFK(childID, fk)
		if err != nil {
			return err
		}
		if parent.tblInfo != nil {
			jobCtx.addRelatedTables(parent)
		}
	}
	return nil
}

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
	is, err := ownerFKInfoSchema(jobCtx)
	if err != nil {
		return ver, err
	}
	var next model.SchemaState
	switch job.SchemaState {
	case model.StateNone:
		if err = checkFKDupName(tblInfo, fkInfo.Name); err != nil {
			return ver, fkError{err: err}
		}
		if err = validateFK(is, job, fkOpAdd{
			schema:        job.SchemaName,
			tbl:           tblInfo,
			edge:          fkInfo,
			fkCheck:       fkCheck,
			checkChildIdx: true,
		}); err != nil {
			return ver, err
		}
		fkInfo.State = model.StateWriteOnly
		fkInfo.ID = allocateFKIndexID(tblInfo)
		tblInfo.ForeignKeys = append(tblInfo.ForeignKeys, fkInfo)
		next = model.StateWriteOnly
	case model.StateWriteOnly:
		delayForAsyncCommit()
		err = checkForeignKeyConstrain(jobCtx.stepCtx, w, job.SchemaName, tblInfo.Name.L, fkInfo, fkCheck)
		if err != nil {
			job.State = model.JobStateRollingback
			return ver, err
		}
		failpoint.InjectCall("afterCheckForeignKeyConstrain")
		next = model.StateWriteReorganization
	case model.StateWriteReorganization:
		next = model.StatePublic
	default:
		return ver, dbterror.ErrInvalidDDLState.GenWithStack("foreign key", job.SchemaState)
	}
	if err := recordFKParents(jobCtx, is, tblInfo.ID, fkInfo); err != nil {
		return ver, err
	}
	if job.SchemaState != model.StateNone {
		// Other foreign keys may have been staged since this one was added.
		if err = setForeignKeyState(tblInfo, fkInfo.Name, next); err != nil {
			job.State = model.JobStateRollingback
			return ver, err
		}
	}
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.SchemaState = next
	if next == model.StatePublic {
		job.FinishTableJob(model.JobStateDone, next, ver, tblInfo)
	}
	return ver, nil
}

func getDropForeignKeyInfo(jobCtx *jobContext, job *model.Job) (*model.TableInfo, *model.DropForeignKeyArgs, error) {
	args, err := model.GetDropForeignKeyArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return nil, nil, err
	}
	tbl, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	return tbl, args, err
}

func precheckDropForeignKey(_ *worker, jobCtx *jobContext, job *model.Job) (bool, error) {
	tbl, args, err := getDropForeignKeyInfo(jobCtx, job)
	if err != nil {
		return false, err
	}
	_, err = checkForeignKeyExists(job, tbl, args.FkName)
	return false, err
}

func onDropForeignKey(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	tblInfo, args, err := getDropForeignKeyInfo(jobCtx, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	return dropForeignKey(jobCtx, job, tblInfo, args.FkName)
}

func checkForeignKeyExists(job *model.Job, tblInfo *model.TableInfo, fkName ast.CIStr) (*model.FKInfo, error) {
	fkInfo := model.FindFKInfoByName(tblInfo.ForeignKeys, fkName.L)
	if fkInfo == nil {
		job.State = model.JobStateCancelled
		return nil, infoschema.ErrForeignKeyNotExists.GenWithStackByArgs(fkName)
	}
	return fkInfo, nil
}

func dropForeignKey(jobCtx *jobContext, job *model.Job, tblInfo *model.TableInfo, fkName ast.CIStr) (ver int64, err error) {
	fkInfo, err := checkForeignKeyExists(job, tblInfo, fkName)
	if err != nil {
		return ver, err
	}
	is, err := ownerFKInfoSchema(jobCtx)
	if err != nil {
		return ver, err
	}
	if err := recordFKParents(jobCtx, is, tblInfo.ID, fkInfo); err != nil {
		return ver, err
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
