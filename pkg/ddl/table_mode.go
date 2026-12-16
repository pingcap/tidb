// Copyright 2025 PingCAP, Inc.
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
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
)

// onAlterTableMode should only be called by alterTableMode, will call updateVersionAndTableInfo
func onAlterTableMode(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	args, err := model.GetAlterTableModeArgs(job)
	if err != nil {
		return ver, err
	}

	var tbInfo *model.TableInfo
	metaMut := jobCtx.metaMut
	tbInfo, err = GetTableInfoAndCancelFaultJob(metaMut, job, job.SchemaID)
	if err != nil {
		return ver, err
	}

	switch tbInfo.Mode {
	case model.TableModeNormal, model.TableModeImport, model.TableModeRestore:
		changed, err := alterTableMode(tbInfo, args)
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, err
		}
		if !changed {
			job.State = model.JobStateDone
			return ver, nil
		}
		// update table info and schema version
		ver, err = updateVersionAndTableInfo(jobCtx, job, tbInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tbInfo)
	default:
		job.State = model.JobStateCancelled
		err = infoschema.ErrInvalidTableModeSet.GenWithStackByArgs(tbInfo.Mode, args.TableMode, tbInfo.Name.O)
	}

	return ver, err
}

// alterTableMode reports whether a schema version needs to be published.
func alterTableMode(tbl *model.TableInfo, args *model.AlterTableModeArgs) (bool, error) {
	if !tbl.Mode.CanTransitionTo(args.TableMode) {
		return false, infoschema.ErrInvalidTableModeSet.GenWithStackByArgs(tbl.Mode, args.TableMode, tbl.Name.O)
	}
	if args.ImportJobID != 0 {
		changed, err := switchImportReplica(tbl, args)
		if err != nil || !changed {
			return false, err
		}
	} else if tbl.SuspendedTiFlashReplica != nil {
		return false, checkTableModeIsNormal(tbl)
	} else if tbl.Mode == args.TableMode {
		return false, nil
	}
	tbl.Mode = args.TableMode
	return true, nil
}

// switchImportReplica runs in the same DDL transaction as the mode change.
// A repeated restore, including cleanup from an earlier job, is a no-op.
func switchImportReplica(tbl *model.TableInfo, args *model.AlterTableModeArgs) (bool, error) {
	saved := tbl.SuspendedTiFlashReplica
	switch args.TableMode {
	case model.TableModeImport:
		if saved != nil && saved.JobID == args.ImportJobID {
			return false, nil
		}
		if tbl.TiFlashReplicaGeneration != args.ReplicaGeneration || tbl.TiFlashReplicaGeneration == args.ImportJobID {
			return false, errors.Errorf("stale TiFlash suspension for import job %d on table %d", args.ImportJobID, tbl.ID)
		}
		if tbl.Mode != model.TableModeNormal || saved != nil || tbl.TiFlashReplica == nil {
			return false, errors.Errorf("cannot suspend TiFlash replica for import job %d on table %d", args.ImportJobID, tbl.ID)
		}
		tbl.SuspendedTiFlashReplica = &model.SuspendedTiFlashReplica{
			JobID:          args.ImportJobID,
			Count:          tbl.TiFlashReplica.Count,
			LocationLabels: tbl.TiFlashReplica.LocationLabels,
		}
		return true, setTiFlashReplica(tbl, ast.TiFlashReplicaSpec{}, false)
	case model.TableModeNormal:
		if saved == nil {
			// OnDone can reach the owner before a previous scheduler's suspend.
			// Invalidate that plan even though there is nothing to restore yet.
			if tbl.Mode != model.TableModeNormal || tbl.TiFlashReplicaGeneration != args.ReplicaGeneration ||
				tbl.TiFlashReplicaGeneration == args.ImportJobID {
				return false, nil
			}
			tbl.TiFlashReplicaGeneration = args.ImportJobID
			return true, nil
		}
		if saved.JobID != args.ImportJobID {
			return false, nil
		}
		tbl.TiFlashReplicaGeneration = args.ImportJobID
		tbl.SuspendedTiFlashReplica = nil
		return true, setTiFlashReplica(tbl, ast.TiFlashReplicaSpec{Count: saved.Count, Labels: saved.LocationLabels}, true)
	default:
		return false, infoschema.ErrInvalidTableModeSet.GenWithStackByArgs(tbl.Mode, args.TableMode, tbl.Name.O)
	}
}

// AlterTableMode creates a DDL job for alter table mode.
func AlterTableMode(de Executor, sctx sessionctx.Context, mode model.TableMode, schemaID, tableID int64) error {
	args := &model.AlterTableModeArgs{
		TableMode: mode,
		SchemaID:  schemaID,
		TableID:   tableID,
	}
	return de.AlterTableMode(sctx, args)
}
