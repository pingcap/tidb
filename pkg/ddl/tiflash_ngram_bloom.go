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
	"cmp"
	"slices"

	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror"
)

// BR filters replica DDL and restores placement separately. Carry the trusted
// request source to the DDL owner without changing the SET/UNSET job arguments.
const ngramBloomRestore = "tiflash_ngram_bloom_restore"

func checkTiFlashNgramBloom(tbl *model.TableInfo, col *model.ColumnInfo, size uint64, restoring bool) error {
	if tbl.TempTableType != model.TempTableNone {
		return dbterror.ErrOptOnTemporaryTable.GenWithStackByArgs("TIFLASH NGRAM_BLOOM")
	}
	if tbl.TableCacheStatusType != model.TableCacheStatusDisable {
		return dbterror.ErrOptOnCacheTable.GenWithStackByArgs("TIFLASH NGRAM_BLOOM")
	}
	if tbl.IsView() || tbl.IsSequence() || col == nil || col.State != model.StatePublic ||
		col.Hidden || col.IsGenerated() || !types.IsString(col.GetType()) {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("TIFLASH NGRAM_BLOOM requires a public, non-generated string column")
	}
	if size != 0 {
		if size != 2 && size != 3 {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("NGRAM_BLOOM GRAM_SIZE must be 2 or 3")
		}
		if !restoring && (tbl.TiFlashReplica == nil || tbl.TiFlashReplica.Count == 0) {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("NGRAM_BLOOM requires a configured TiFlash replica")
		}
	}
	return nil
}

func (e *executor) modifyTiFlashNgramBloom(ctx sessionctx.Context, ident ast.Ident, spec *ast.AlterTableSpec) error {
	schema, t, err := e.getSchemaAndTableByIdent(ident)
	if err != nil {
		return err
	}
	tbl := t.Meta()
	col := findColumnByName(pmodel.NewCIStr(spec.Name).L, tbl)
	if col == nil {
		return infoschema.ErrColumnNotExists.GenWithStackByArgs(spec.Name, tbl.Name)
	}
	if (spec.Tp == ast.AlterTableUnsetTiFlashNgramBloom) != (spec.Num == 0) {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("only SET takes a GRAM_SIZE of 2 or 3")
	}
	vars := ctx.GetSessionVars()
	restoring := vars.InRestrictedSQL && vars.RequestSourceType == kv.InternalTxnBR
	if err := checkTiFlashNgramBloom(tbl, col, spec.Num, restoring); err != nil {
		return err
	}
	job := &model.Job{
		Version: model.GetJobVerInUse(), Type: model.ActionModifyTiFlashNgramBloom,
		SchemaID: schema.ID, SchemaName: schema.Name.L,
		TableID: tbl.ID, TableName: tbl.Name.L,
		BinlogInfo: &model.HistoryInfo{}, CDCWriteSource: vars.CDCWriteSource,
		SQLMode: vars.SQLMode,
	}
	if restoring {
		job.SessionVars = map[string]string{ngramBloomRestore: "1"}
	}
	return e.doDDLJob2(ctx, job, &model.ModifyTiFlashNgramBloomArgs{ColumnID: col.ID, GramSize: spec.Num})
}

func onModifyTiFlashNgramBloom(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	args, err := model.GetModifyTiFlashNgramBloomArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, err
	}
	tbl, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return 0, err
	}
	// Resolve by the original ID on the owner. A same-name replacement is a different column.
	_, restoring := job.GetSessionVars(ngramBloomRestore)
	if err = checkTiFlashNgramBloom(tbl, tbl.FindColumnByID(args.ColumnID), args.GramSize, restoring); err != nil {
		job.State = model.JobStateCancelled
		return 0, err
	}
	configs := tbl.TiFlashNgramBloom
	pos, found := slices.BinarySearchFunc(configs, args.ColumnID, func(c model.TiFlashNgramBloomColumn, id int64) int {
		return cmp.Compare(c.ColumnID, id)
	})
	switch {
	case found && args.GramSize == 0:
		tbl.TiFlashNgramBloom = slices.Delete(configs, pos, pos+1)
	case found && configs[pos].GramSize != args.GramSize:
		configs[pos].GramSize = args.GramSize
	case !found && args.GramSize != 0:
		tbl.TiFlashNgramBloom = slices.Insert(configs, pos, model.TiFlashNgramBloomColumn{ColumnID: args.ColumnID, GramSize: args.GramSize})
	default:
		job.FinishTableJob(model.JobStateDone, model.StatePublic, 0, tbl)
		return 0, nil
	}
	ver, err = updateVersionAndTableInfo(jobCtx, job, tbl, true)
	if err != nil {
		return ver, err
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tbl)
	return ver, nil
}
