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
	"fmt"
	"slices"

	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/dbterror"
)

// BR filters replica DDL and restores placement separately. Carry the trusted
// request source to the DDL owner without changing the SET/UNSET job arguments.
const ngramBloomRestore = "tiflash_ngram_bloom_restore"

func isTiFlashNgramBloomSpec(spec *ast.AlterTableSpec) bool {
	return spec.Tp == ast.AlterTableSetTiFlashNgramBloom || spec.Tp == ast.AlterTableUnsetTiFlashNgramBloom
}

// Match the stored types accepted by TiFlash's LIKE filter parser. IsString
// also accepts an unspecified type, which cannot produce a summary.
func isNgramBloomColumn(col *model.ColumnInfo) bool {
	tp := col.GetType()
	return !col.Hidden && !col.IsGenerated() && (types.IsTypeChar(tp) || types.IsTypeVarchar(tp) || types.IsTypeBlob(tp))
}

func ngramBloomColumnTooShort(col *model.ColumnInfo, size uint64) bool {
	return col.GetFlen() != types.UnspecifiedLength && col.GetFlen() < int(size)
}

// Report the owner's actual collation, which can change after job submission.
// LIKE (including LOWER(column) LIKE) needs a negative binary collation ID.
func warnNgramBloomCollation(job *model.Job, column, collation string) {
	switch collation {
	case "binary", "utf8_bin", "utf8mb4_bin":
		if collate.NewCollationEnabled() {
			return
		}
	}
	job.Warning = toTError(fmt.Errorf("TiFlash NGRAM_BLOOM on column %s (default collation %s): LIKE pruning requires the new collation protocol with binary, utf8_bin or utf8mb4_bin. Ordinary LIKE may not use the summaries even when built, incurring extra write CPU and storage costs", column, collation))
}

func checkTiFlashNgramBloom(tbl *model.TableInfo, col *model.ColumnInfo, size uint64, restoring bool) error {
	if tbl.TempTableType != model.TempTableNone {
		return dbterror.ErrOptOnTemporaryTable.GenWithStackByArgs("TIFLASH NGRAM_BLOOM")
	}
	if tbl.TableCacheStatusType != model.TableCacheStatusDisable {
		return dbterror.ErrOptOnCacheTable.GenWithStackByArgs("TIFLASH NGRAM_BLOOM")
	}
	if tbl.IsView() || tbl.IsSequence() || col == nil || col.State != model.StatePublic ||
		!isNgramBloomColumn(col) {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("TIFLASH NGRAM_BLOOM requires a public, non-generated string column")
	}
	if size != 0 {
		if size != 2 && size != 3 {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("NGRAM_BLOOM GRAM_SIZE must be 2 or 3")
		}
		if ngramBloomColumnTooShort(col, size) {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("NGRAM_BLOOM column length must be at least GRAM_SIZE")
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
	col := findColumnByName(ast.NewCIStr(spec.Name).L, tbl)
	if col == nil {
		return infoschema.ErrColumnNotExists.GenWithStackByArgs(spec.Name, tbl.Name)
	}
	if (spec.Tp == ast.AlterTableUnsetTiFlashNgramBloom) != (spec.Num == 0) {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("only SET takes a GRAM_SIZE of 2 or 3")
	}
	// Incremental BR restore skips TiFlash replica DDL. Check the session's request
	// source so only internal BR sessions can replay SET without a configured replica.
	vars := ctx.GetSessionVars() //nolint:forbidigo
	restoring := vars.InRestrictedSQL && vars.RequestSourceType == kv.InternalTxnBR
	if err := checkTiFlashNgramBloom(tbl, col, spec.Num, restoring); err != nil {
		return err
	}
	job := &model.Job{
		Version:        model.GetJobVerInUse(),
		Type:           model.ActionModifyTiFlashNgramBloom,
		SchemaID:       schema.ID,
		SchemaName:     schema.Name.L,
		TableID:        tbl.ID,
		TableName:      tbl.Name.L,
		BinlogInfo:     &model.HistoryInfo{},
		CDCWriteSource: vars.CDCWriteSource,
		SQLMode:        vars.SQLMode,
	}
	if restoring {
		job.SessionVars = map[string]string{ngramBloomRestore: "1"}
	}
	return e.doDDLJob2(ctx, job, &model.ModifyTiFlashNgramBloomArgs{ColumnID: col.ID, GramSize: spec.Num})
}

// BR replays the SQL by name. A RENAME ahead of this job can change the
// column name after submission, while the owner's binding by ID stays valid.
func rebindTiFlashNgramBloomJob(job *model.Job, table, column ast.CIStr, size uint64) error {
	// Preserve the submitted SQL if BR can replay it with its empty SQL mode.
	// Otherwise rebuild the standalone statement from the validated job arguments.
	p := parser.New()
	p.SetSQLMode(0)
	stmt, err := p.ParseOneStmt(job.Query, job.Charset, job.Collate)
	if alter, ok := stmt.(*ast.AlterTableStmt); err == nil && ok && len(alter.Specs) == 1 {
		spec := alter.Specs[0]
		if isTiFlashNgramBloomSpec(spec) && spec.Name == column.O && spec.Num == size {
			return nil
		}
	}
	spec := &ast.AlterTableSpec{Tp: ast.AlterTableSetTiFlashNgramBloom, Name: column.O, Num: size}
	if size == 0 {
		spec.Tp = ast.AlterTableUnsetTiFlashNgramBloom
	}
	query, err := restoreNodeToCanonicalSQL(&ast.AlterTableStmt{
		Table: &ast.TableName{Schema: ast.NewCIStr(job.SchemaName), Name: table},
		Specs: []*ast.AlterTableSpec{spec},
	})
	if err != nil {
		return err
	}
	job.Query = query
	return nil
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
	_, restoring := job.GetSystemVars(ngramBloomRestore)
	col := tbl.FindColumnByID(args.ColumnID)
	if err = checkTiFlashNgramBloom(tbl, col, args.GramSize, restoring); err != nil {
		job.State = model.JobStateCancelled
		return 0, err
	}
	if err = rebindTiFlashNgramBloomJob(job, tbl.Name, col.Name, args.GramSize); err != nil {
		job.State = model.JobStateCancelled
		return 0, err
	}
	if args.GramSize != 0 && !restoring {
		warnNgramBloomCollation(job, col.Name.O, col.GetCollate())
	}
	configs := tbl.TiFlashNgramBloom
	pos, found := slices.BinarySearchFunc(configs, args.ColumnID, func(c model.TiFlashNgramBloomColumn, id int64) int {
		return cmp.Compare(c.ColumnID, id)
	})
	switch {
	case found && args.GramSize == 0:
		tbl.TiFlashNgramBloom = slices.Delete(configs, pos, pos+1)
	case found:
		configs[pos].GramSize = args.GramSize
	case args.GramSize != 0:
		tbl.TiFlashNgramBloom = slices.Insert(configs, pos, model.TiFlashNgramBloomColumn{ColumnID: args.ColumnID, GramSize: args.GramSize})
	}
	// Publish a diff even for repeated SET/UNSET. Older BR versions stop scanning
	// incremental DDL history at a job with schema version zero.
	ver, err = updateVersionAndTableInfo(jobCtx, job, tbl, true)
	if err != nil {
		return ver, err
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tbl)
	return ver, nil
}
