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
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl/jobsubmit"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemacontext "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/metabuild"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/tikv/client-go/v2/tikv"
	pdhttp "github.com/tikv/pd/client/http"
	"go.uber.org/zap"
)

const (
	// affinityTableGroupBatchSize is the number of PD affinity groups in a
	// request. PD writes this many groups with their label rules in one etcd
	// transaction, so a request succeeds or fails as a whole.
	affinityTableGroupBatchSize = 60
	// maxReportedAffinityGroupIDs limits the PD affinity group IDs in an error.
	maxReportedAffinityGroupIDs = 10
)

// CreateAffinityTableGroup implements the DDL interface.
func (e *executor) CreateAffinityTableGroup(ctx sessionctx.Context, stmt *ast.CreateAffinityTableGroupStmt) error {
	group, err := buildAffinityTableGroupInfo(stmt)
	if err != nil {
		return err
	}
	if !vardef.EnableAffinityTableGroup.Load() {
		return dbterror.ErrAffinityTableGroupUnavailable.GenWithStackByArgs(vardef.TiDBEnableAffinityTableGroup + " is OFF")
	}
	// A group in another state is being dropped. The job waits for that DROP.
	if old, ok := e.infoCache.GetLatest().AffinityTableGroupByName(group.Name); ok && old.State == model.StatePublic {
		if stmt.IfNotExists {
			appendAffinityTableGroupExistsWarning(ctx, group, old)
			return nil
		}
		return infoschema.ErrAffinityTableGroupExists.GenWithStackByArgs(group.Name.O)
	}
	if err := infosync.CheckAffinityTableGroupSupported(e.ctx); err != nil {
		return err
	}
	currentID, err := meta.NewReader(e.store.GetSnapshot(kv.MaxVersion)).GetGlobalID()
	if err != nil {
		return errors.Trace(err)
	}
	// The job allocates two more IDs: its own and that of the group.
	if err := jobsubmit.CheckAffinityTableGroupIDBudget(currentID, 2, group); err != nil {
		return err
	}
	// Probe PD with an ID in the format that the job uses, before reserving IDs.
	if _, err := affinity.GetExistingGroups(e.ctx, []string{affinityTableGroupOrdinalID(e.store.GetCodec(), 1, 0)}); err != nil {
		return dbterror.ErrAffinityTableGroupUnavailable.GenWithStackByArgs("failed to read affinity groups from PD: " + err.Error())
	}

	err = e.doDDLJob2(ctx, &model.Job{
		Version:             model.GetJobVerInUse(),
		SchemaName:          group.Name.L,
		Type:                model.ActionCreateAffinityTableGroup,
		BinlogInfo:          &model.HistoryInfo{},
		CDCWriteSource:      ctx.GetSessionVars().CDCWriteSource,
		InvolvingSchemaInfo: []model.InvolvingSchemaInfo{{AffinityTableGroup: group.Name.L}},
		SQLMode:             ctx.GetSessionVars().SQLMode,
	}, &model.AffinityTableGroupArgs{GroupInfo: group})
	if stmt.IfNotExists && infoschema.ErrAffinityTableGroupExists.Equal(err) {
		old, _ := e.infoCache.GetLatest().AffinityTableGroupByName(group.Name)
		appendAffinityTableGroupExistsWarning(ctx, group, old)
		return nil
	}
	return err
}

// DropAffinityTableGroup implements the DDL interface.
func (e *executor) DropAffinityTableGroup(ctx sessionctx.Context, stmt *ast.DropAffinityTableGroupStmt) error {
	group, ok := e.infoCache.GetLatest().AffinityTableGroupByName(stmt.GroupName)
	err := infoschema.ErrAffinityTableGroupNotExists.GenWithStackByArgs(stmt.GroupName.O)
	if ok {
		if err := infosync.CheckAffinityTableGroupSupported(e.ctx); err != nil {
			return err
		}
		if err := checkAffinityTableGroupNotInUseFromInfoSchema(e.infoCache.GetLatest(), group); err != nil {
			return err
		}
		err = e.doDDLJob2(ctx, &model.Job{
			Version:             model.GetJobVerInUse(),
			SchemaID:            group.ID,
			SchemaName:          group.Name.L,
			SchemaState:         model.StatePublic,
			Type:                model.ActionDropAffinityTableGroup,
			BinlogInfo:          &model.HistoryInfo{},
			CDCWriteSource:      ctx.GetSessionVars().CDCWriteSource,
			InvolvingSchemaInfo: []model.InvolvingSchemaInfo{{AffinityTableGroup: group.Name.L}},
			SQLMode:             ctx.GetSessionVars().SQLMode,
		}, &model.AffinityTableGroupArgs{GroupInfo: &model.AffinityTableGroupInfo{ID: group.ID, Name: group.Name}})
	}
	if stmt.IfExists && infoschema.ErrAffinityTableGroupNotExists.Equal(err) {
		ctx.GetSessionVars().StmtCtx.AppendNote(err)
		return nil
	}
	return err
}

func buildAffinityTableGroupInfo(stmt *ast.CreateAffinityTableGroupStmt) (*model.AffinityTableGroupInfo, error) {
	if stmt.GroupName.L == "" {
		return nil, dbterror.ErrInvalidAffinityTableGroup.GenWithStackByArgs("the group name is empty")
	}
	// The statement cannot be restored as a TiDB special comment with such a name.
	if strings.Contains(stmt.GroupName.O, "*/") {
		return nil, dbterror.ErrInvalidAffinityTableGroup.GenWithStackByArgs("the group name contains '*/'")
	}
	if err := checkTooLongTable(stmt.GroupName); err != nil {
		return nil, err
	}
	if stmt.Partitions < 1 || stmt.Partitions > model.MaxAffinityTableGroupPartitions {
		return nil, dbterror.ErrInvalidAffinityTableGroup.GenWithStackByArgs(
			fmt.Sprintf("PARTITIONS must be between 1 and %d", model.MaxAffinityTableGroupPartitions))
	}
	memberSlots := uint64(model.DefAffinityTableGroupMemberSlots)
	if stmt.MemberSlots != nil {
		memberSlots = *stmt.MemberSlots
	}
	if memberSlots < 1 || memberSlots > model.MaxAffinityTableGroupMemberSlots {
		return nil, dbterror.ErrInvalidAffinityTableGroup.GenWithStackByArgs(
			fmt.Sprintf("MEMBER_SLOTS must be between 1 and %d", model.MaxAffinityTableGroupMemberSlots))
	}
	if stmt.Partitions*memberSlots > model.MaxAffinityTableGroupIDs {
		return nil, dbterror.ErrInvalidAffinityTableGroup.GenWithStackByArgs(
			fmt.Sprintf("PARTITIONS * MEMBER_SLOTS must not exceed %d", model.MaxAffinityTableGroupIDs))
	}
	return &model.AffinityTableGroupInfo{
		Name:        stmt.GroupName,
		Partitions:  int64(stmt.Partitions),
		MemberSlots: int64(memberSlots),
	}, nil
}

// appendAffinityTableGroupExistsWarning reports for IF NOT EXISTS that the group
// exists. It is a warning if the existing group has another definition. The
// existing group is nil if it cannot be read.
func appendAffinityTableGroupExistsWarning(ctx sessionctx.Context, group, existing *model.AffinityTableGroupInfo) {
	stmtCtx := ctx.GetSessionVars().StmtCtx
	if existing != nil && (existing.Partitions != group.Partitions || existing.MemberSlots != group.MemberSlots) {
		stmtCtx.AppendWarning(infoschema.ErrAffinityTableGroupExists.GenWithStack(
			"Affinity table group '%s' already exists with PARTITIONS %d MEMBER_SLOTS = %d",
			existing.Name.O, existing.Partitions, existing.MemberSlots))
		return
	}
	stmtCtx.AppendNote(infoschema.ErrAffinityTableGroupExists.FastGenByArgs(group.Name.O))
}

// affinityTableGroupOrdinalID returns the PD affinity group ID of a partition ordinal.
// Classic format: _tidb_tg_{groupID}_i{ordinal}.
// NextGen format: _tidb_ks{keyspaceID}_tg_{groupID}_i{ordinal}.
func affinityTableGroupOrdinalID(codec tikv.Codec, groupID, ordinal int64) string {
	return fmt.Sprintf("%stg_%d_i%d", affinityGroupIDPrefix(codec), groupID, ordinal)
}

// pdAffinityTableGroup is the state that PD should have for an affinity table group.
type pdAffinityTableGroup struct {
	// ids is in the order of partition ordinals.
	ids    []string
	ranges map[string][]pdhttp.AffinityGroupKeyRange
}

func newPDAffinityTableGroup(codec tikv.Codec, group *model.AffinityTableGroupInfo) *pdAffinityTableGroup {
	g := &pdAffinityTableGroup{
		ids:    make([]string, 0, group.Partitions),
		ranges: make(map[string][]pdhttp.AffinityGroupKeyRange, group.Partitions),
	}
	for i := range group.Partitions {
		id := affinityTableGroupOrdinalID(codec, group.ID, i)
		start, end := group.OrdinalRange(i)
		g.ids = append(g.ids, id)
		g.ranges[id] = []pdhttp.AffinityGroupKeyRange{buildAffinityGroupIDRange(codec, start, end)}
	}
	return g
}

// compare reads the affinity groups in PD. A group is matched if PD has it with
// the expected key range, conflicting if PD has another range for its ID, and
// missing otherwise.
func (g *pdAffinityTableGroup) compare(ctx context.Context) (matched, missing, conflicting []string, _ error) {
	for batch := range slices.Chunk(g.ids, affinityTableGroupBatchSize) {
		states, err := affinity.GetExistingGroups(ctx, batch)
		if err != nil {
			return nil, nil, nil, err
		}
		ranges, err := affinity.GetGroupRanges(ctx, batch)
		if err != nil {
			return nil, nil, nil, err
		}
		for _, id := range batch {
			actual, ok := ranges[id]
			switch {
			case !ok || (actual != nil && len(actual) == 0):
				missing = append(missing, id)
			case !slices.EqualFunc(actual, g.ranges[id], func(a, b pdhttp.AffinityGroupKeyRange) bool {
				return bytes.Equal(a.StartKey, b.StartKey) && bytes.Equal(a.EndKey, b.EndKey)
			}):
				conflicting = append(conflicting, id)
			case states[id] == nil:
				missing = append(missing, id)
			default:
				matched = append(matched, id)
			}
		}
	}
	return matched, missing, conflicting, nil
}

// ensure creates the missing affinity groups. PD skips a group whose ID exists
// without checking its range, so ensure reads the groups back.
func (g *pdAffinityTableGroup) ensure(ctx context.Context) error {
	_, missing, conflicting, err := g.compare(ctx)
	if err != nil {
		return err
	}
	if len(conflicting) == 0 && len(missing) > 0 {
		for batch := range slices.Chunk(missing, affinityTableGroupBatchSize) {
			groups := make(map[string][]pdhttp.AffinityGroupKeyRange, len(batch))
			for _, id := range batch {
				groups[id] = g.ranges[id]
			}
			if err := affinity.CreateGroupsIfNotExists(ctx, groups); err != nil {
				return err
			}
		}
		if _, missing, conflicting, err = g.compare(ctx); err != nil {
			return err
		}
	}
	if len(conflicting) > 0 {
		return dbterror.ErrAffinityTableGroupInconsistent.GenWithStackByArgs(
			"affinity groups with other key ranges exist: " + summarizeAffinityGroupIDs(conflicting))
	}
	if len(missing) > 0 {
		return errors.Errorf("affinity groups are still missing in PD after creation: %s", summarizeAffinityGroupIDs(missing))
	}
	return nil
}

func summarizeAffinityGroupIDs(ids []string) string {
	if len(ids) <= maxReportedAffinityGroupIDs {
		return strings.Join(ids, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(ids[:maxReportedAffinityGroupIDs], ", "), len(ids)-maxReportedAffinityGroupIDs)
}

func affinityTableGroupStepCtx(jobCtx *jobContext) context.Context {
	if jobCtx.stepCtx != nil {
		return jobCtx.stepCtx
	}
	return jobCtx.ctx
}

// onCreateAffinityTableGroup creates the affinity groups in PD before the group
// becomes visible. The step can be repeated after a failure or an owner change.
func onCreateAffinityTableGroup(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetAffinityTableGroupArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	group := args.GroupInfo
	ctx := affinityTableGroupStepCtx(jobCtx)
	pdGroup := newPDAffinityTableGroup(jobCtx.store.GetCodec(), group)
	if job.IsRollingback() {
		return ver, rollbackCreateAffinityTableGroup(ctx, job, pdGroup)
	}

	if err := infosync.CheckAffinityTableGroupSupported(ctx); err != nil {
		if dbterror.ErrAffinityTableGroupUnavailable.Equal(err) {
			job.State = model.JobStateRollingback
		}
		return ver, errors.Trace(err)
	}
	groups, err := jobCtx.metaMut.ListAffinityTableGroups()
	if err != nil {
		return ver, errors.Trace(err)
	}
	if slices.ContainsFunc(groups, func(g *model.AffinityTableGroupInfo) bool { return g.Name.L == group.Name.L }) {
		// Jobs of the same name run one by one, so this job has not written PD.
		job.State = model.JobStateCancelled
		return ver, infoschema.ErrAffinityTableGroupExists.GenWithStackByArgs(group.Name.O)
	}

	if err := pdGroup.ensure(ctx); err != nil {
		if dbterror.ErrAffinityTableGroupInconsistent.Equal(err) {
			job.State = model.JobStateRollingback
		} else if !affinity.IsRetryableGroupError(err) {
			job.State = model.JobStateRollingback
			err = dbterror.ErrAffinityTableGroupInconsistent.GenWithStackByArgs("PD rejected the request: " + err.Error())
		}
		return ver, errors.Trace(err)
	}

	group.State = model.StatePublic
	if err := jobCtx.metaMut.CreateAffinityTableGroup(group); err != nil {
		return ver, errors.Trace(err)
	}
	job.SchemaID = group.ID
	ver, err = updateSchemaVersion(jobCtx, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishDBJob(model.JobStateDone, model.StatePublic, ver, nil)
	return ver, nil
}

// rollingbackCreateAffinityTableGroup leaves the PD cleanup to the next step, as
// a cancelled job does not run again.
func rollingbackCreateAffinityTableGroup(_ *jobContext, job *model.Job) (ver int64, _ error) {
	// A rolling back job writes its args back, so they must be decoded.
	if _, err := model.GetAffinityTableGroupArgs(job); err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	job.State = model.JobStateRollingback
	return ver, dbterror.ErrCancelledDDLJob
}

// rollbackCreateAffinityTableGroup deletes the affinity groups that the job
// created, which are those with both the expected IDs and key ranges.
func rollbackCreateAffinityTableGroup(ctx context.Context, job *model.Job, pdGroup *pdAffinityTableGroup) error {
	matched, _, _, err := pdGroup.compare(ctx)
	if err == nil {
		err = affinity.DeleteGroupsWithRetry(ctx, matched)
	}
	if err != nil {
		logutil.DDLLogger().Warn("failed to delete affinity groups while rolling back an affinity table group",
			zap.Int64("jobID", job.ID), zap.Bool("retryable", affinity.IsRetryableGroupError(err)), zap.Error(err))
		if affinity.IsRetryableGroupError(err) {
			// The job records the returned error as its result. Keep the one that
			// started the rollback.
			if job.Error != nil {
				return job.Error
			}
			return errors.Trace(err)
		}
	}
	job.State = model.JobStateRollbackDone
	job.SchemaState = model.StateNone
	return nil
}

// onDropAffinityTableGroup only moves forward after the group is delete-only.
func onDropAffinityTableGroup(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	group, err := jobCtx.metaMut.GetAffinityTableGroup(job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if group == nil {
		job.State = model.JobStateCancelled
		return ver, infoschema.ErrAffinityTableGroupNotExists.GenWithStackByArgs(job.SchemaName)
	}
	ctx := affinityTableGroupStepCtx(jobCtx)
	switch group.State {
	case model.StatePublic:
		if err := infosync.CheckAffinityTableGroupSupported(ctx); err != nil {
			if dbterror.ErrAffinityTableGroupUnavailable.Equal(err) {
				job.State = model.JobStateCancelled
			}
			return ver, errors.Trace(err)
		}
		if err := checkAffinityTableGroupNotInUse(jobCtx, group); err != nil {
			if dbterror.ErrAffinityTableGroupInUse.Equal(err) {
				job.State = model.JobStateCancelled
			}
			return ver, errors.Trace(err)
		}
		group.State = model.StateDeleteOnly
		if err := jobCtx.metaMut.UpdateAffinityTableGroup(group); err != nil {
			return ver, errors.Trace(err)
		}
		job.SchemaState = model.StateDeleteOnly
		ver, err = updateSchemaVersion(jobCtx, job)
		return ver, errors.Trace(err)
	case model.StateDeleteOnly:
		// The IDs contain the unique group ID, so delete them whatever ranges they have.
		ids := newPDAffinityTableGroup(jobCtx.store.GetCodec(), group).ids
		if err := affinity.DeleteGroupsWithRetry(ctx, ids); err != nil {
			return ver, errors.Trace(err)
		}
		// The deletion also succeeds if PD has no affinity API, so read back.
		remaining, err := affinity.GetExistingGroups(ctx, ids)
		if err != nil {
			return ver, errors.Trace(err)
		}
		if len(remaining) > 0 {
			return ver, errors.Errorf("%d affinity groups of affinity table group %d remain in PD after deletion", len(remaining), group.ID)
		}
		if err := jobCtx.metaMut.DropAffinityTableGroup(group.ID); err != nil {
			return ver, errors.Trace(err)
		}
		ver, err = updateSchemaVersion(jobCtx, job)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.FinishDBJob(model.JobStateDone, model.StateNone, ver, nil)
		return ver, nil
	default:
		return ver, dbterror.ErrInvalidDDLState.GenWithStackByArgs("affinity table group", group.State)
	}
}

func checkAffinityTableGroupNotInUse(jobCtx *jobContext, group *model.AffinityTableGroupInfo) error {
	currVer, err := jobCtx.metaMut.GetSchemaVersion()
	if err != nil {
		return errors.Trace(err)
	}
	if is := jobCtx.infoCache.GetLatest(); is != nil && is.SchemaMetaVersion() == currVer {
		return checkAffinityTableGroupNotInUseFromInfoSchema(is, group)
	}
	stepCtx := affinityTableGroupStepCtx(jobCtx)
	return jobCtx.metaMut.IterDatabases(func(dbInfo *model.DBInfo) error {
		if err := stepCtx.Err(); err != nil {
			return err
		}
		return jobCtx.metaMut.IterTables(dbInfo.ID, func(tblInfo *model.TableInfo) error {
			if err := stepCtx.Err(); err != nil {
				return err
			}
			return checkAffinityTableGroupNotUsedByTable(tblInfo, group)
		})
	})
}

func checkAffinityTableGroupNotInUseFromInfoSchema(is infoschema.InfoSchema, group *model.AffinityTableGroupInfo) error {
	for _, tables := range is.ListTablesWithSpecialAttribute(infoschemacontext.AffinityAttribute) {
		for _, tblInfo := range tables.TableInfos {
			if err := checkAffinityTableGroupNotUsedByTable(tblInfo, group); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkAffinityTableGroupNotUsedByTable(tblInfo *model.TableInfo, group *model.AffinityTableGroupInfo) error {
	if tblInfo.IsAffinityTableGroupMember() && tblInfo.Affinity.GroupID == group.ID {
		return dbterror.ErrAffinityTableGroupInUse.GenWithStackByArgs(group.Name.O)
	}
	return nil
}

func checkNotAffinityTableGroupMember(tblInfo *model.TableInfo, op string) error {
	if tblInfo.IsAffinityTableGroupMember() {
		return dbterror.ErrAffinityTableGroupMember.GenWithStackByArgs(op + " is not supported")
	}
	return nil
}

// handleAffinityTableGroupOption marks the table as a member if the statement
// has the AFFINITY TABLE GROUP option. It checks what is only visible in the
// statement, and prepareAffinityTableGroupMember checks the rest.
func handleAffinityTableGroupOption(ctx *metabuild.Context, s *ast.CreateTableStmt, tbInfo *model.TableInfo) error {
	var groupOption *ast.TableOption
	conflict := ""
	for _, op := range s.Options {
		switch op.Tp {
		case ast.TableOptionAffinityTableGroup:
			groupOption = op
		case ast.TableOptionAffinity:
			conflict = "the AFFINITY option"
		case ast.TableOptionPreSplitRegion:
			conflict = "PRE_SPLIT_REGIONS"
		}
	}
	if groupOption == nil {
		return nil
	}
	if tbInfo.TempTableType != model.TempTableNone {
		return dbterror.ErrOptOnTemporaryTable.GenWithStackByArgs("AFFINITY TABLE GROUP")
	}
	if conflict != "" {
		return dbterror.ErrAffinityTableGroupMember.GenWithStackByArgs(conflict + " is not supported")
	}
	if tbInfo.PreSplitRegions > 0 {
		tbInfo.PreSplitRegions = 0
		ctx.AppendWarning(errors.NewNoStackErrorf("%s is ignored for a member table of an affinity table group", vardef.TiDBPreSplitRegions))
	}
	tbInfo.Affinity = &model.TableAffinityInfo{Level: ast.TableAffinityLevelPartitionGroup, GroupName: groupOption.StrValue}
	return nil
}

// prepareAffinityTableGroupMember checks a new member table against its group
// before the job is submitted, and sets the group ID.
func (e *executor) prepareAffinityTableGroupMember(ctx sessionctx.Context, dbInfo *model.DBInfo, tbInfo *model.TableInfo, idAllocated bool) error {
	if idAllocated {
		return dbterror.ErrAffinityTableGroupMember.GenWithStackByArgs("creation with preallocated IDs is not supported")
	}
	if !vardef.EnableAffinityTableGroup.Load() {
		return dbterror.ErrAffinityTableGroupUnavailable.GenWithStackByArgs(vardef.TiDBEnableAffinityTableGroup + " is OFF")
	}
	group, ok := e.infoCache.GetLatest().AffinityTableGroupByName(ast.NewCIStr(tbInfo.Affinity.GroupName))
	if !ok || group.State != model.StatePublic {
		return infoschema.ErrAffinityTableGroupNotExists.GenWithStackByArgs(tbInfo.Affinity.GroupName)
	}
	if err := infosync.CheckAffinityTableGroupSupported(e.ctx); err != nil {
		return err
	}
	if err := checkAffinityTableGroupMemberDefinition(ctx, dbInfo, tbInfo, group); err != nil {
		return err
	}
	if err := jobsubmit.CheckAffinityTableGroupSlots(meta.NewReader(e.store.GetSnapshot(kv.MaxVersion)), group); err != nil {
		return err
	}
	tbInfo.Affinity.GroupID, tbInfo.Affinity.GroupName = group.ID, group.Name.O
	return nil
}

// checkAffinityTableGroupMemberDefinition rejects definitions that would route
// rows differently from the other members of the group, or that would keep the
// partitions with the same ordinal out of one Region.
func checkAffinityTableGroupMemberDefinition(ctx sessionctx.Context, dbInfo *model.DBInfo, tbInfo *model.TableInfo, group *model.AffinityTableGroupInfo) error {
	invalid := func(format string, args ...any) error {
		return dbterror.ErrAffinityTableGroupMember.GenWithStackByArgs(fmt.Sprintf(format, args...))
	}

	pi := tbInfo.GetPartitionInfo()
	if pi == nil || pi.Type != ast.PartitionTypeHash {
		return invalid("the table must be partitioned by HASH")
	}
	if int64(len(pi.Definitions)) != group.Partitions {
		return invalid("the table has %d partitions, but the group has %d", len(pi.Definitions), group.Partitions)
	}
	if pi.Num != uint64(group.Partitions) {
		return invalid("the HASH partition count is %d, but the group has %d", pi.Num, group.Partitions)
	}
	expr, err := expression.ParseSimpleExpr(ctx.GetExprCtx(), pi.Expr, expression.WithTableInfo("", tbInfo))
	if err != nil {
		return errors.Trace(err)
	}
	var partCol *model.ColumnInfo
	if col, ok := expr.(*expression.Column); ok {
		partCol = model.FindColumnInfoByID(tbInfo.Columns, col.ID)
	}
	if partCol == nil || !isIntCol(partCol) {
		return invalid("the partitioning expression must be an integer column")
	}
	if partCol.IsVirtualGenerated() {
		return invalid("the partitioning column must not be a virtual generated column")
	}

	if len(tbInfo.ForeignKeys) > 0 {
		// The general check skips foreign keys whose parent table does not exist.
		return infoschema.ErrForeignKeyOnPartitioned
	}
	for _, idx := range tbInfo.Indices {
		if idx.Global {
			return invalid("global index '%s' is not supported", idx.Name.O)
		}
		if idx.IsColumnarIndex() {
			return invalid("columnar, vector or full-text index '%s' is not supported", idx.Name.O)
		}
	}
	if tbInfo.TiFlashReplica != nil && tbInfo.TiFlashReplica.Count > 0 {
		return invalid("TiFlash replica is not supported")
	}
	if ref := tbInfo.PlacementPolicyRef; ref != nil {
		if dbInfo.PlacementPolicyRef != nil && dbInfo.PlacementPolicyRef.ID == ref.ID {
			return invalid("placement policy '%s' inherited from database '%s' is not supported; add PLACEMENT POLICY = DEFAULT to the table", ref.Name.O, dbInfo.Name.O)
		}
		return invalid("placement policy '%s' is not supported", ref.Name.O)
	}
	for _, def := range pi.Definitions {
		if def.PlacementPolicyRef != nil {
			return invalid("placement policy '%s' of partition '%s' is not supported", def.PlacementPolicyRef.Name.O, def.Name.O)
		}
	}
	if hasExplicitRegionSplitConfig(tbInfo) {
		return invalid("a SPLIT clause is not supported")
	}
	if has, err := hasStorageClass(tbInfo.EngineAttribute, tbInfo); err != nil {
		return err
	} else if has {
		return invalid("storage class is not supported")
	}
	return nil
}

// warnFewAffinityTableGroupSlots warns if the slot that the new member took
// leaves less than 10% of the slots of the group.
func (e *executor) warnFewAffinityTableGroupSlots(ctx sessionctx.Context, tbInfo *model.TableInfo) {
	group, ok := e.infoCache.GetLatest().AffinityTableGroupByName(ast.NewCIStr(tbInfo.Affinity.GroupName))
	if !ok || group.ID != tbInfo.Affinity.GroupID {
		return
	}
	left := group.StartID + group.MemberSlots - 1 - tbInfo.Partition.Definitions[0].ID
	if left*10 < group.MemberSlots {
		ctx.GetSessionVars().StmtCtx.AppendWarning(errors.NewNoStackErrorf(
			"affinity table group '%s' has %d of %d member slots left", group.Name.O, left, group.MemberSlots))
	}
}

// checkAffinityTableGroupMemberInOwner checks the group and the physical IDs
// again, because the group may have been dropped after the submission.
func checkAffinityTableGroupMemberInOwner(jobCtx *jobContext, job *model.Job, tbInfo *model.TableInfo) error {
	if err := infosync.CheckAffinityTableGroupSupported(affinityTableGroupStepCtx(jobCtx)); err != nil {
		if dbterror.ErrAffinityTableGroupUnavailable.Equal(err) {
			job.State = model.JobStateCancelled
		}
		return err
	}
	group, err := jobCtx.metaMut.GetAffinityTableGroup(tbInfo.Affinity.GroupID)
	if err != nil {
		return errors.Trace(err)
	}
	if group == nil || group.State != model.StatePublic {
		job.State = model.JobStateCancelled
		return infoschema.ErrAffinityTableGroupNotExists.GenWithStackByArgs(tbInfo.Affinity.GroupName)
	}
	nextSlot, err := jobCtx.metaMut.GetAffinityTableGroupNextSlot(group.ID)
	if err != nil {
		return errors.Trace(err)
	}
	if !checkAffinityTableGroupMemberPartitionIDs(group, nextSlot, tbInfo, true) {
		job.State = model.JobStateCancelled
		return dbterror.ErrInvalidDDLJob.GenWithStack(
			"Invalid DDL job: the partition IDs are not those of an allocated slot of affinity table group %d", group.ID)
	}
	return nil
}

// checkAffinityTableGroupMemberPartitionIDs checks that every partition ID of
// tbInfo falls in the reserved range of its ordinal and uses an allocated slot.
// When sameSlot is true (CREATE TABLE), all partitions must share one slot;
// when false (RECOVER / FLASHBACK), each partition may use any allocated slot.
func checkAffinityTableGroupMemberPartitionIDs(
	group *model.AffinityTableGroupInfo,
	nextSlot int64,
	tbInfo *model.TableInfo,
	sameSlot bool,
) bool {
	pi := tbInfo.GetPartitionInfo()
	if pi == nil || int64(len(pi.Definitions)) != group.Partitions {
		return false
	}
	var expectedSlot int64
	for i, def := range pi.Definitions {
		start, _ := group.OrdinalRange(int64(i))
		slot := def.ID - start
		if slot < 0 || slot >= nextSlot {
			return false
		}
		if sameSlot {
			if i == 0 {
				expectedSlot = slot
			} else if slot != expectedSlot {
				return false
			}
		}
	}
	return true
}

// recoveredDegradedMemberTables summarizes member tables that were recovered as
// regular partitioned tables because their affinity table group was dropped or
// is being dropped. Sample size is capped so job.Warning stays bounded even for
// large schemas recovered via LoadTablesOnExecute.
type recoveredDegradedMemberTables struct {
	total      int
	firstTable string
	firstGroup string
	sample     []string
}

func (r *recoveredDegradedMemberTables) add(tableName, groupName string) {
	r.total++
	if r.total == 1 {
		r.firstTable = tableName
		r.firstGroup = groupName
	}
	if len(r.sample) < maxReportedAffinityGroupIDs {
		r.sample = append(r.sample, tableName)
	}
}

func (r *recoveredDegradedMemberTables) warning() *terror.Error {
	if r.total == 0 {
		return nil
	}
	if r.total == 1 {
		return toTError(errors.NewNoStackErrorf(
			"affinity table group '%s' no longer exists; recovered table '%s' as a regular partitioned table",
			r.firstGroup, r.firstTable))
	}
	tables := strings.Join(r.sample, ", ")
	if r.total > len(r.sample) {
		tables = fmt.Sprintf("%s and %d more", tables, r.total-len(r.sample))
	}
	return toTError(errors.NewNoStackErrorf(
		"recovered %d tables (%s) as regular partitioned tables because their affinity table groups no longer exist",
		r.total, tables))
}

// resolveRecoveredAffinityTableGroupMember validates a recovered member table
// against its historical GroupID. If the group is still public, the table
// stays a member and keeps its physical partition IDs without consuming a new
// slot. If the group is missing or delete-only, the table is recovered as a
// regular HASH-partitioned table with its physical partition IDs preserved.
func resolveRecoveredAffinityTableGroupMember(
	t *meta.Mutator,
	job *model.Job,
	tbInfo *model.TableInfo,
	degraded *recoveredDegradedMemberTables,
) error {
	if !tbInfo.IsAffinityTableGroupMember() {
		return nil
	}
	var group *model.AffinityTableGroupInfo
	if tbInfo.Affinity.GroupID > 0 {
		var err error
		group, err = t.GetAffinityTableGroup(tbInfo.Affinity.GroupID)
		if err != nil {
			return errors.Trace(err)
		}
	}
	if group == nil || group.State != model.StatePublic {
		groupName := tbInfo.Affinity.GroupName
		if group != nil {
			groupName = group.Name.O
		}
		tbInfo.Affinity = nil
		if degraded != nil {
			degraded.add(tbInfo.Name.O, groupName)
		}
		return nil
	}
	nextSlot, err := t.GetAffinityTableGroupNextSlot(group.ID)
	if err != nil {
		return errors.Trace(err)
	}
	if !checkAffinityTableGroupMemberPartitionIDs(group, nextSlot, tbInfo, false) {
		job.State = model.JobStateCancelled
		return dbterror.ErrInvalidDDLJob.GenWithStack(
			"Invalid DDL job: the partition IDs are not allocated slots of affinity table group %d", group.ID)
	}
	if tbInfo.Affinity.GroupName != group.Name.O {
		aff := *tbInfo.Affinity
		aff.GroupName = group.Name.O
		tbInfo.Affinity = &aff
	}
	return nil
}
