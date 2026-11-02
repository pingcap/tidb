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

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	pkdbrepl "github.com/pingcap/tidb/pkg/domain/pkdb_repl"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemacontext "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/tikv/pd/client/constants"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// pkdbCleanupActivatedTiFlash distinguishes activation from CHANGE SOURCE,
// which uses the same cleanup protocol while the cluster remains a standby.
func pkdbCleanupActivatedTiFlash(ctx context.Context, cli *clientv3.Client, cleanup func(context.Context) error) error {
	resp, err := cli.Get(ctx, constants.PkdbEtcdStandbyModeKey)
	if err != nil {
		return err
	}
	if len(resp.Kvs) != 1 {
		return errors.New("missing standby mode during replication cleanup")
	}
	switch string(resp.Kvs[0].Value) {
	case "1":
		return nil
	case "0":
		// PD has already opened storage writes. Wait for this TiDB's role
		// watcher before submitting the internal DDL jobs that persist readiness.
		pkdbrepl.CheckStandbyBlocking(ctx)
		if err := ctx.Err(); err != nil {
			return err
		}
		return cleanup(ctx)
	default:
		return errors.New("invalid standby mode during replication cleanup")
	}
}

// pkdbTiFlashAvailabilityIDs includes partially ready partitions even when the
// logical table is unavailable. All copied readiness must be cleared before
// activation completes; replica count and placement labels remain user intent.
func pkdbTiFlashAvailabilityIDs(tbl *model.TableInfo) []int64 {
	if tbl.TiFlashReplica == nil {
		return nil
	}
	var ids []int64
	if tbl.TiFlashReplica.Available {
		ids = append(ids, tbl.ID)
	}
	if tbl.GetPartitionInfo() != nil {
		ids = append(ids, tbl.TiFlashReplica.AvailablePartitionIDs...)
	}
	return ids
}

const pkdbTiFlashActivationQuery = "/* pkdb: clear inherited TiFlash readiness during activation */"

// pkdbInvalidateTiFlashAvailability runs before PD acknowledges activation's
// cleanup. A stopped/joined scheduler provides an exclusive maintenance window;
// explicit canonical worker dispatch keeps persistence and schema sync without
// waiting behind user-paused jobs. Marked jobs survive cancellation/owner change.
func (d *ddl) pkdbInvalidateTiFlashAvailability(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	maintenance := d.pkdbActivation.Load()
	if maintenance == nil {
		return errors.New("TiFlash activation cleanup requires the local DDL owner")
	}
	return maintenance.run(ctx, d.pkdbResetTiFlashUnderMaintenance)
}

func (d *ddl) pkdbResetTiFlashUnderMaintenance(ctx context.Context, scheduler *jobScheduler) error {
	// Refresh SQL's catalog before reading the copied system job table, too.
	if err := d.schemaLoader.Reload(); err != nil {
		return err
	}
	sctx, err := d.sessPool.Get()
	if err != nil {
		return err
	}
	wk := newWorker(ctx, generalWorker, d.sessPool, d.delRangeMgr, d.ddlCtx)
	wk.sess = sess.NewSession(sctx)
	wk.seqAllocator = &scheduler.seqAllocator
	defer wk.Close()

	// These notifications were validated against the old primary's TiFlash.
	// Retain every job's pause/progress fields, but never let a later resumed
	// notification turn inherited readiness back on in this cluster.
	if err := pkdbDiscardInheritedTiFlashReady(ctx, wk.sess); err != nil {
		return err
	}
	jobs, err := GetAllDDLJobs(ctx, sctx)
	if err != nil {
		return err
	}
	for _, job := range jobs {
		if job.Query == pkdbTiFlashActivationQuery && job.Type == model.ActionUpdateTiFlashReplicaStatus {
			// The metadata commit may precede owner loss or failed schema sync.
			// Complete durable maintenance jobs even when their flags are false.
			if err := pkdbRunTiFlashMaintenanceJob(ctx, scheduler, wk, job.ID); err != nil {
				return err
			}
		}
	}
	// FORCE_COMMIT may expose catalog changes beyond the former checkpoint.
	if err := d.schemaLoader.Reload(); err != nil {
		return err
	}
	is := d.infoCache.GetLatest()
	if is == nil {
		return errors.New("schema is unavailable during TiFlash activation cleanup")
	}
	return pkdbResetTiFlashReadyFlags(ctx, is, func(db *model.DBInfo, tbl *model.TableInfo, id int64) error {
		job := &model.Job{
			Version: model.GetJobVerInUse(), State: model.JobStateQueueing,
			SchemaID: db.ID, TableID: tbl.ID, SchemaName: db.Name.L, FullSchemaName: db.Name,
			TableName: tbl.Name.L, FullTableName: tbl.Name,
			Type: model.ActionUpdateTiFlashReplicaStatus, BinlogInfo: &model.HistoryInfo{},
			CDCWriteSource: sctx.GetSessionVars().CDCWriteSource, SQLMode: sctx.GetSessionVars().SQLMode,
			Query: pkdbTiFlashActivationQuery,
		}
		args := &model.UpdateTiFlashReplicaStatusArgs{PhysicalID: id, Available: false}
		wrapper := NewJobWrapperWithArgs(job, args, false)
		// Keep a normal durable job row, ID, MDL registration and history. Only
		// dispatch is special, and only while all ordinary workers are joined.
		err := d.jobSubmitter.GenGIDAndInsertJobsWithRetry(ctx, wk.sess, []*JobWrapper{wrapper})
		// Submission can allocate a notification before a cancelled/failed
		// commit. This runner has no external submitter to reclaim that entry.
		defer d.executor.delJobDoneCh(job.ID)
		if err != nil {
			return err
		}
		failpoint.InjectCall("pkdbAfterActivationTiFlashJobInserted", job.ID)
		err = pkdbRunTiFlashMaintenanceJob(ctx, scheduler, wk, job.ID)
		return errors.Annotatef(err, "clear inherited TiFlash readiness for %s.%s physical ID %d", db.Name, tbl.Name, id)
	})
}

func pkdbDiscardInheritedTiFlashReady(ctx context.Context, se *sess.Session) (err error) {
	if err = se.Begin(ctx); err != nil {
		return err
	}
	defer se.Rollback()
	jobs, err := getJobsBySQL(ctx, se, JobTable, "1 order by job_id")
	if err != nil {
		return err
	}
	for _, job := range jobs {
		if job.Type != model.ActionUpdateTiFlashReplicaStatus {
			continue
		}
		args, err := model.GetUpdateTiFlashReplicaStatusArgs(job)
		if err != nil {
			return err
		}
		if !args.Available {
			continue
		}
		args.Available = false
		job.FillArgs(args)
		if err := updateDDLJob2Table(ctx, se, job, true); err != nil {
			return err
		}
	}
	// Optimistic conflicts with concurrent ADMIN PAUSE/RESUME are propagated;
	// the next attempt re-reads jobs instead of overwriting an operator's state.
	return se.Commit(ctx)
}

func pkdbRunTiFlashMaintenanceJob(ctx context.Context, scheduler *jobScheduler, wk *worker, id int64) error {
	defer scheduler.ddlJobDoneChMap.Delete(id)
	jobCtx := scheduler.getJobRunCtx(id, nil)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		job, err := scheduler.sysTblMgr.GetJobByID(ctx, id)
		if err != nil {
			return err
		}
		args, err := model.GetUpdateTiFlashReplicaStatusArgs(job.Job)
		if err != nil {
			return err
		}
		if job.Type != model.ActionUpdateTiFlashReplicaStatus || job.Query != pkdbTiFlashActivationQuery || args.Available {
			return errors.Errorf("job %d is not a TiFlash activation maintenance job", id)
		}
		if job.IsPaused() {
			return errors.Errorf("TiFlash activation maintenance job %d was paused", id)
		}
		if err = scheduler.transitOneJobStepAndWaitSync(wk, jobCtx, job); err != nil {
			return err
		}
		if job.InFinalState() {
			if job.Error != nil {
				return job.Error
			}
			return nil
		}
		// The normal state machine finalizes a done job in its next step.
		// No other job can consume this row in the exclusive window.
	}
}

func pkdbResetTiFlashReadyFlags(
	ctx context.Context,
	is infoschema.InfoSchema,
	reset func(*model.DBInfo, *model.TableInfo, int64) error,
) error {
	for _, dbTables := range is.ListTablesWithSpecialAttribute(infoschemacontext.TiFlashAttribute) {
		db, ok := is.SchemaByName(dbTables.DBName)
		if !ok {
			return errors.New("database is unavailable during TiFlash activation cleanup")
		}
		for _, tbl := range dbTables.TableInfos {
			for _, id := range pkdbTiFlashAvailabilityIDs(tbl) {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := reset(db, tbl, id); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
