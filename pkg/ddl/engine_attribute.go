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
	"context"
	"encoding/json"
	"fmt"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// checkStorageClassAdmission gates new SQL requests, not metadata parsing or
// execution of already accepted jobs. CREATE checks built metadata to cover LIKE;
// ALTER checks only its requested attribute so unrelated changes remain available.
func checkStorageClassAdmission(engineAttribute string, tbInfo *model.TableInfo) error {
	if config.GetGlobalConfig().EnableStorageClass {
		return nil
	}
	has, err := hasStorageClass(engineAttribute, tbInfo)
	if err != nil {
		return err
	}
	if has {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("Storage class is disabled; set enable-storage-class = true in the TiDB configuration")
	}
	return nil
}

// hasStorageClass returns whether engineAttribute or tbInfo, which can be nil,
// has storage class settings.
func hasStorageClass(engineAttribute string, tbInfo *model.TableInfo) (bool, error) {
	has := false
	if engineAttribute != "" {
		attr, err := model.ParseEngineAttributeFromString(engineAttribute)
		if err != nil {
			return false, dbterror.ErrEngineAttributeInvalidFormat.GenWithStackByArgs(fmt.Sprintf("'%v'", err))
		}
		has = attr.StorageClass != nil
	}
	if tbInfo != nil {
		has = has || tbInfo.StorageClassTier != "" || len(tbInfo.StorageClassTransitions) > 0
		if tbInfo.Partition != nil {
			for _, part := range tbInfo.Partition.Definitions {
				has = has || part.StorageClassTier != "" || len(part.StorageClassTransitions) > 0
			}
		}
	}
	return has, nil
}

func handleEngineAttributeForCreateTable(input string, tbInfo *model.TableInfo) error {
	attr, err := model.ParseEngineAttributeFromString(input)
	if err != nil {
		return dbterror.ErrEngineAttributeInvalidFormat.GenWithStackByArgs(fmt.Sprintf("'%v'", err))
	}

	// Keep the original string for SHOW CREATE TABLE.
	tbInfo.EngineAttribute = input

	if attr.StorageClass != nil {
		settings, err := BuildStorageClassSettingsFromJSON(attr.StorageClass)
		if err != nil {
			return errors.Trace(err)
		}

		logutil.BgLogger().Info("storage class: create table with settings",
			zap.Int64("tableID", tbInfo.ID), zap.Any("settings", settings))

		if err = BuildStorageClassForTable(tbInfo, settings); err != nil {
			return errors.Trace(err)
		}
	}

	// Handle other fields in the future.

	return nil
}

func getStorageClassSettingsFromTableInfo(tbInfo *model.TableInfo) (*model.StorageClassSettings, error) {
	attr, err := model.ParseEngineAttributeFromString(tbInfo.EngineAttribute)
	if err != nil {
		return nil, dbterror.ErrEngineAttributeInvalidFormat.GenWithStackByArgs(fmt.Sprintf("'%v'", err))
	}

	if attr.StorageClass == nil {
		return nil, nil
	}

	settings, err := BuildStorageClassSettingsFromJSON(attr.StorageClass)
	if err != nil {
		return nil, errors.Trace(err)
	}

	logutil.BgLogger().Info("storage class: get settings from table info",
		zap.Int64("tableID", tbInfo.ID), zap.Any("settings", settings))
	return settings, nil
}

func rebuildStorageClassForPartitions(tbInfo *model.TableInfo, partitions []model.PartitionDefinition) error {
	settings, err := getStorageClassSettingsFromTableInfo(tbInfo)
	if err != nil || settings == nil {
		return errors.Trace(err)
	}
	return BuildStorageClassForPartitions(partitions, tbInfo, settings)
}

func precheckModifyEngineAttribute(_ *worker, jobCtx *jobContext, job *model.Job) (bool, error) {
	_, _, _, err := checkEngineAttribute(jobCtx, job)
	return false, err
}

func checkEngineAttribute(jobCtx *jobContext, job *model.Job) (*model.TableInfo, *model.ModifyTableEngineAttributeArgs, *model.EngineAttribute, error) {
	args, err := model.GetModifyTableEngineAttributeArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return nil, nil, nil, errors.Trace(err)
	}
	intervalRecalculation := job.Type == model.ActionRecalculateStorageClassInterval

	attr, err := model.ParseEngineAttributeFromString(args.EngineAttribute)
	if err != nil {
		job.State = model.JobStateCancelled
		return nil, nil, nil, errors.Trace(err)
	}

	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return nil, nil, nil, errors.Trace(err)
	}

	// An older SQL node submits a new rule without the admission checks, so the
	// owner repeats them, as the schema read-only check does.
	if !intervalRecalculation {
		if err := checkStorageClassLessThanPartitionKey(args.EngineAttribute, tblInfo); err != nil {
			job.State = model.JobStateCancelled
			return nil, nil, nil, err
		}
		if err := checkStorageClassIntervalCompatibility(jobCtx.ctx, args.EngineAttribute); err != nil {
			job.State = model.JobStateCancelled
			return nil, nil, nil, err
		}
	}

	return tblInfo, args, attr, nil
}

func (w *worker) onModifyTableEngineAttribute(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	tblInfo, args, attr, err := checkEngineAttribute(jobCtx, job)
	if err != nil {
		return ver, err
	}
	intervalRecalculation := job.Type == model.ActionRecalculateStorageClassInterval
	if intervalRecalculation && tblInfo.EngineAttribute != args.EngineAttribute {
		logutil.BgLogger().Info("storage class interval recalculation skipped, engine attribute changed",
			zap.Int64("tableID", tblInfo.ID), zap.String("table", tblInfo.Name.O))
		job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
		return ver, nil
	}
	// SQL cannot change a table in import or restore mode. The recalculation
	// does not go through SQL, so it leaves such a table alone: a log restore
	// replays schema changes onto it at a fixed timestamp, which a newer
	// metadata write would hide.
	if intervalRecalculation && tblInfo.Mode != model.TableModeNormal {
		logutil.BgLogger().Info("storage class interval recalculation skipped, table is not in normal mode",
			zap.Int64("tableID", tblInfo.ID), zap.String("table", tblInfo.Name.O), zap.Stringer("mode", tblInfo.Mode))
		job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
		return ver, nil
	}

	oldState := snapshotPhysicalStorageClasses(tblInfo)

	if intervalRecalculation {
		// Move only the partitions that newly cross their less_than time from
		// STANDARD to IA, evaluated on the current metadata with the owner's
		// time. Other partitions keep their tiers, so one the rules would move
		// out of IA, for example after the clock moved back, neither moves nor
		// blocks the others.
		changes, err := evalStorageClassIntervalChanges(tblInfo, storageClassIntervalNow())
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
		if len(changes.toIA) == 0 {
			logutil.BgLogger().Info("storage class interval recalculation skipped, no partition changes",
				zap.Int64("tableID", tblInfo.ID), zap.String("table", tblInfo.Name.O))
			job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
			return ver, nil
		}
		logutil.BgLogger().Info("storage class interval recalculation moves partitions to IA",
			zap.Int64("tableID", tblInfo.ID), zap.String("table", tblInfo.Name.O),
			zap.Strings("partitions", applyStorageClassIntervalChanges(tblInfo, changes)))
	} else {
		// Keep the original string for SHOW CREATE TABLE.
		tblInfo.EngineAttribute = args.EngineAttribute
		if err := onAlterTableStorageClassSettings(attr.StorageClass, tblInfo); err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
	}
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if attr.StorageClass != nil && kerneltype.IsNextGen() {
		pending, err := prepareExplicitStorageClassTransition(jobCtx, job, tblInfo, oldState)
		if err != nil {
			return ver, errors.Trace(err)
		}
		pending.schemaVersion = ver
		if pending.schemaVersion == 0 && job.MultiSchemaInfo != nil && job.MultiSchemaInfo.SkipVersion {
			pending.schemaVersion = jobCtx.sharedMultiSchemaVersion
		}
		if pending.schemaVersion <= 0 {
			return ver, errors.New("storage class transition schema version is unavailable")
		}
		if jobCtx.deferStorageClassTransitionStaging {
			jobCtx.pendingStorageClassTransitions = append(jobCtx.pendingStorageClassTransitions, pending)
		} else if err := pending.stage(jobCtx.stepCtx, w.sess, jobCtx.storageClassTransitionManager); err != nil {
			return ver, errors.Trace(err)
		}
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

type pendingStorageClassTransition struct {
	tblInfo       *model.TableInfo
	old           map[int64]physicalStorageClass
	schemaVersion int64
	startTS       uint64
	schemaName    string
	tableName     string
}

func prepareExplicitStorageClassTransition(
	jobCtx *jobContext,
	job *model.Job,
	tblInfo *model.TableInfo,
	old map[int64]physicalStorageClass,
) (pendingStorageClassTransition, error) {
	startTS := job.RealStartTS
	if startTS == 0 {
		startTS = job.StartTS
	}
	if startTS == 0 {
		startTS = jobCtx.metaMut.StartTS
	}
	if startTS == 0 {
		return pendingStorageClassTransition{}, errors.New("storage class transition start TSO is unavailable")
	}
	dbInfo, err := jobCtx.metaMut.GetDatabase(job.SchemaID)
	if err != nil {
		return pendingStorageClassTransition{}, errors.Trace(err)
	}
	return pendingStorageClassTransition{
		tblInfo:    tblInfo.Clone(),
		old:        old,
		startTS:    startTS,
		schemaName: dbInfo.Name.O,
		tableName:  tblInfo.Name.O,
	}, nil
}

func (pending pendingStorageClassTransition) stage(
	ctx context.Context,
	se *sess.Session,
	manager *storageClassTransitionManager,
) error {
	err := stageStorageClassTransitions(
		ctx,
		se,
		manager,
		pending.tblInfo,
		pending.old,
		pending.schemaVersion,
		pending.startTS,
		pending.schemaName,
		pending.tableName,
	)
	return errors.Trace(err)
}

func (w *worker) flushPendingStorageClassTransitions(jobCtx *jobContext) error {
	for _, pending := range jobCtx.pendingStorageClassTransitions {
		if err := pending.stage(jobCtx.stepCtx, w.sess, jobCtx.storageClassTransitionManager); err != nil {
			return errors.Trace(err)
		}
	}
	jobCtx.pendingStorageClassTransitions = nil
	return nil
}

func onAlterTableStorageClassSettings(storageClass json.RawMessage, tblInfo *model.TableInfo) error {
	if storageClass == nil {
		return nil
	}

	settings, err := BuildStorageClassSettingsFromJSON(storageClass)
	if err != nil {
		return errors.Trace(err)
	}

	logutil.BgLogger().Info("storage class: alter table settings",
		zap.Int64("tableID", tblInfo.ID), zap.Any("settings", settings))

	if err = BuildStorageClassForTable(tblInfo, settings); err != nil {
		return errors.Trace(err)
	}
	if tblInfo.Partition != nil && len(tblInfo.Partition.Definitions) > 0 {
		if err = BuildStorageClassForPartitions(tblInfo.Partition.Definitions, tblInfo, settings); err != nil {
			return errors.Trace(err)
		}
	}

	return nil
}

func (e *executor) alterTableEngineAttribute(bctx *multiSchemaBuildCtx, ctx sessionctx.Context, ident ast.Ident, engineAttribute string) error {
	is := e.infoCache.GetLatest()
	schema, ok := is.SchemaByName(ident.Schema)
	if !ok {
		return infoschema.ErrDatabaseNotExists.GenWithStackByArgs(ident.Schema)
	}

	tb, err := is.TableByName(e.ctx, ident.Schema, ident.Name)
	if err != nil {
		return errors.Trace(infoschema.ErrTableNotExists.GenWithStackByArgs(ident.Schema, ident.Name))
	}
	if _, err = model.ParseEngineAttributeFromString(engineAttribute); err != nil {
		return dbterror.ErrEngineAttributeInvalidFormat.GenWithStackByArgs(fmt.Sprintf("'%v'", err))
	}
	if err = checkStorageClassLessThanPartitionKey(engineAttribute, tb.Meta()); err != nil {
		return err
	}
	if err = checkStorageClassIntervalCompatibility(e.ctx, engineAttribute); err != nil {
		return err
	}

	job := &model.Job{
		Version:        model.GetJobVerInUse(),
		SchemaID:       schema.ID,
		TableID:        tb.Meta().ID,
		SchemaName:     schema.Name.L,
		TableName:      tb.Meta().Name.L,
		Type:           model.ActionModifyEngineAttribute,
		BinlogInfo:     &model.HistoryInfo{},
		CDCWriteSource: ctx.GetSessionVars().CDCWriteSource,
		SQLMode:        ctx.GetSessionVars().SQLMode,
	}
	args := &model.ModifyTableEngineAttributeArgs{
		EngineAttribute: engineAttribute,
	}
	err = e.submitOrCollect(bctx, ctx, NewJobWrapperWithArgs(job, args, false))
	return errors.Trace(err)
}
