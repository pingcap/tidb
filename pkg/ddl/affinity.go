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
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl/label"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	tikv "github.com/tikv/client-go/v2/tikv"
	pdhttp "github.com/tikv/pd/client/http"
	"go.uber.org/zap"
)

const affinityCleanupTimeout = 10 * time.Second

// affinityPDGate serializes PD affinity group mutations on the DDL owner
// between affinity-changing DDL execution and the background affinityReconciler.
type affinityPDGate struct {
	sem chan struct{}
}

func newAffinityPDGate() *affinityPDGate {
	return &affinityPDGate{sem: make(chan struct{}, 1)}
}

func (g *affinityPDGate) lock(ctx context.Context) error {
	if g == nil {
		return nil
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if ctx == nil {
		g.sem <- struct{}{}
		return nil
	}
	select {
	case g.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *affinityPDGate) unlock() {
	if g == nil {
		return
	}
	<-g.sem
}

// GetTableAffinityGroupID returns the affinity group ID for a table, including
// the keyspace ID when the table uses a NextGen keyspace codec.
// Classic format: _tidb_t_{tableID}.
// NextGen format: _tidb_ks{keyspaceID}_t_{tableID}.
func GetTableAffinityGroupID(codec tikv.Codec, tableID int64) string {
	if label.UseKeyspaceAwareRules(codec) {
		return fmt.Sprintf("_tidb_ks%d_t_%d", codec.GetKeyspaceID(), tableID)
	}
	return fmt.Sprintf("_tidb_t_%d", tableID)
}

// GetPartitionAffinityGroupID returns the affinity group ID for a partition,
// including the keyspace ID when the partition uses a NextGen keyspace codec.
// Classic format: _tidb_pt_{tableID}_p{partitionID}.
// NextGen format: _tidb_ks{keyspaceID}_pt_{tableID}_p{partitionID}.
func GetPartitionAffinityGroupID(codec tikv.Codec, tableID, partitionID int64) string {
	if label.UseKeyspaceAwareRules(codec) {
		return fmt.Sprintf("_tidb_ks%d_pt_%d_p%d", codec.GetKeyspaceID(), tableID, partitionID)
	}
	return fmt.Sprintf("_tidb_pt_%d_p%d", tableID, partitionID)
}

// ParseAffinityGroupID strictly parses an affinity group ID belonging to the
// namespace of codec (Classic or the current NextGen keyspace).
// It rejects IDs from other keyspaces, Classic IDs under NextGen, NextGen IDs
// under Classic, non-_tidb_ IDs, non-positive IDs, leading zeros, and trailing data.
func ParseAffinityGroupID(codec tikv.Codec, groupID string) (tableID, partitionID int64, isPartition, ok bool) {
	prefix := "_tidb_"
	if label.UseKeyspaceAwareRules(codec) {
		prefix = fmt.Sprintf("_tidb_ks%d_", codec.GetKeyspaceID())
	}
	rest, hasPrefix := strings.CutPrefix(groupID, prefix)
	if !hasPrefix {
		return 0, 0, false, false
	}

	if rawTableID, isTable := strings.CutPrefix(rest, "t_"); isTable {
		tid, err := strconv.ParseInt(rawTableID, 10, 64)
		if err != nil || tid <= 0 || GetTableAffinityGroupID(codec, tid) != groupID {
			return 0, 0, false, false
		}
		return tid, 0, false, true
	}

	if rawPart, isPart := strings.CutPrefix(rest, "pt_"); isPart {
		rawTableID, rawPartID, found := strings.Cut(rawPart, "_p")
		if !found {
			return 0, 0, false, false
		}
		tid, err1 := strconv.ParseInt(rawTableID, 10, 64)
		pid, err2 := strconv.ParseInt(rawPartID, 10, 64)
		if err1 != nil || err2 != nil || tid <= 0 || pid <= 0 || GetPartitionAffinityGroupID(codec, tid, pid) != groupID {
			return 0, 0, false, false
		}
		return tid, pid, true, true
	}

	return 0, 0, false, false
}

func buildAffinityGroupKeyRange(codec tikv.Codec, physicalID int64) pdhttp.AffinityGroupKeyRange {
	startKey := tablecodec.EncodeTablePrefix(physicalID)
	endKey := tablecodec.EncodeTablePrefix(physicalID + 1)
	if codec != nil {
		startKey, endKey = codec.EncodeRegionRange(startKey, endKey)
	}
	return pdhttp.AffinityGroupKeyRange{
		StartKey: startKey,
		EndKey:   endKey,
	}
}

// buildAffinityGroupDefinitions constructs affinity group definitions based on table's affinity configuration.
// It generates affinity group IDs in two different formats depending on the affinity level.
// In NextGen, the keyspace ID is included with an explicit marker to keep IDs
// unique when different keyspaces allocate the same table ID.
func buildAffinityGroupDefinitions(codec tikv.Codec, tblInfo *model.TableInfo, partitionDefs []model.PartitionDefinition) (map[string][]pdhttp.AffinityGroupKeyRange, error) {
	if tblInfo == nil || tblInfo.Affinity == nil {
		return nil, nil
	}

	switch tblInfo.Affinity.Level {
	case ast.TableAffinityLevelTable:
		groupID := GetTableAffinityGroupID(codec, tblInfo.ID)
		return map[string][]pdhttp.AffinityGroupKeyRange{
			groupID: {buildAffinityGroupKeyRange(codec, tblInfo.ID)},
		}, nil
	case ast.TableAffinityLevelPartition:
		definitions := partitionDefs
		if definitions == nil && tblInfo.GetPartitionInfo() != nil {
			definitions = tblInfo.GetPartitionInfo().Definitions
		}
		if len(definitions) == 0 {
			return nil, errors.Errorf("partition affinity requires partition definitions for table %s (ID: %d), table metadata may be corrupted", tblInfo.Name.O, tblInfo.ID)
		}

		groups := make(map[string][]pdhttp.AffinityGroupKeyRange, len(definitions))
		for _, def := range definitions {
			groupID := GetPartitionAffinityGroupID(codec, tblInfo.ID, def.ID)
			groups[groupID] = []pdhttp.AffinityGroupKeyRange{buildAffinityGroupKeyRange(codec, def.ID)}
		}
		return groups, nil
	default:
		return nil, errors.Errorf("invalid affinity level: %s for table %s (ID: %d)", tblInfo.Affinity.Level, tblInfo.Name.O, tblInfo.ID)
	}
}

func collectAffinityGroupIDs(groups map[string][]pdhttp.AffinityGroupKeyRange) []string {
	if len(groups) == 0 {
		return nil
	}
	ids := make([]string, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	return ids
}

// createTableAffinityGroupsInPD creates affinity groups for a table in PD.
// With no partition definitions, it uses all partitions of the table.
// Callers that intend to create groups for only selected partitions must skip
// this call if their selection is empty. Callers must handle creation errors
// according to whether the DDL can still be rolled back.
// Used by: CREATE TABLE, ALTER TABLE AFFINITY = 'xxx'.
func createTableAffinityGroupsInPD(jobCtx *jobContext, tblInfo *model.TableInfo, partitionDefs ...model.PartitionDefinition) error {
	return createReplacementAffinityGroupsInPD(jobCtx, tblInfo, nil, partitionDefs...)
}

// createReplacementAffinityGroupsInPD creates the affinity groups of a table in
// PD as createTableAffinityGroupsInPD does. A new group takes the balance policy
// of the group that inheritPolicyFrom maps its ID to, so that the groups that
// TRUNCATE creates keep the policies of the groups they replace.
// Used by: TRUNCATE TABLE, TRUNCATE PARTITION.
func createReplacementAffinityGroupsInPD(jobCtx *jobContext, tblInfo *model.TableInfo, inheritPolicyFrom map[string]string, partitionDefs ...model.PartitionDefinition) error {
	if tblInfo == nil || tblInfo.Affinity == nil {
		return nil
	}

	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = jobCtx.ctx
	}
	codec := jobCtx.store.GetCodec()

	if len(partitionDefs) == 0 {
		partitionDefs = nil
	}
	groups, err := buildAffinityGroupDefinitions(codec, tblInfo, partitionDefs)
	if err != nil {
		return errors.Trace(err)
	}

	if len(groups) == 0 {
		return nil
	}

	failpoint.InjectCall("beforeAffinityDDLPDOp")
	if err := jobCtx.affinityPDGate.lock(ctx); err != nil {
		return errors.Trace(err)
	}
	defer jobCtx.affinityPDGate.unlock()

	logutil.DDLLogger().Info("creating affinity groups in PD",
		zap.Int64("tableID", tblInfo.ID),
		zap.Strings("groupIDs", collectAffinityGroupIDs(groups)),
		zap.Int("inheritPolicyCount", len(inheritPolicyFrom)))
	if err := affinity.CreateReplacementGroupsIfNotExists(ctx, groups, inheritPolicyFrom); err != nil {
		return errors.Trace(err)
	}

	return nil
}

// affinityPolicySourcesOfTruncateTable maps the affinity groups that TRUNCATE
// TABLE creates for newTblInfo to the groups of oldTblInfo they replace. The
// partitions keep their order and get new IDs.
func affinityPolicySourcesOfTruncateTable(codec tikv.Codec, oldTblInfo, newTblInfo *model.TableInfo) map[string]string {
	if oldTblInfo.Affinity == nil || newTblInfo.Affinity == nil || oldTblInfo.Affinity.Level != newTblInfo.Affinity.Level {
		return nil
	}
	switch newTblInfo.Affinity.Level {
	case ast.TableAffinityLevelTable:
		return map[string]string{
			GetTableAffinityGroupID(codec, newTblInfo.ID): GetTableAffinityGroupID(codec, oldTblInfo.ID),
		}
	case ast.TableAffinityLevelPartition:
		oldPi, newPi := oldTblInfo.GetPartitionInfo(), newTblInfo.GetPartitionInfo()
		if oldPi == nil || newPi == nil || len(oldPi.Definitions) != len(newPi.Definitions) {
			return nil
		}
		sources := make(map[string]string, len(newPi.Definitions))
		for i := range newPi.Definitions {
			newID := GetPartitionAffinityGroupID(codec, newTblInfo.ID, newPi.Definitions[i].ID)
			sources[newID] = GetPartitionAffinityGroupID(codec, oldTblInfo.ID, oldPi.Definitions[i].ID)
		}
		return sources
	default:
		return nil
	}
}

// affinityPolicySourcesOfTruncatePartition maps the affinity groups of the
// partitions that TRUNCATE PARTITION gives the IDs newIDs to the groups of the
// partitions with the IDs oldIDs.
func affinityPolicySourcesOfTruncatePartition(codec tikv.Codec, tblInfo *model.TableInfo, oldIDs, newIDs []int64) map[string]string {
	if tblInfo.Affinity == nil || tblInfo.Affinity.Level != ast.TableAffinityLevelPartition {
		return nil
	}
	sources := make(map[string]string, len(newIDs))
	for i := range newIDs {
		sources[GetPartitionAffinityGroupID(codec, tblInfo.ID, newIDs[i])] = GetPartitionAffinityGroupID(codec, tblInfo.ID, oldIDs[i])
	}
	return sources
}

// affinityPolicyGroupIDs returns the IDs of the affinity groups whose balance
// policy ALTER TABLE ... AFFINITY_POLICY sets: all the groups of the table, or
// the groups of the named partitions.
func affinityPolicyGroupIDs(codec tikv.Codec, tblInfo *model.TableInfo, partitionNames []ast.CIStr) ([]string, error) {
	if tblInfo.Affinity == nil {
		return nil, dbterror.ErrCannotSetAffinityOnTable.FastGenByArgs("AFFINITY_POLICY", "table without AFFINITY")
	}
	if len(partitionNames) == 0 {
		groups, err := buildAffinityGroupDefinitions(codec, tblInfo, nil)
		if err != nil {
			return nil, errors.Trace(err)
		}
		ids := collectAffinityGroupIDs(groups)
		slices.Sort(ids)
		return ids, nil
	}
	if tblInfo.Affinity.Level != ast.TableAffinityLevelPartition {
		return nil, dbterror.ErrCannotSetAffinityOnTable.FastGenByArgs(
			"AFFINITY_POLICY", fmt.Sprintf("partition of a table with AFFINITY='%s'", tblInfo.Affinity.Level))
	}
	ids := make([]string, 0, len(partitionNames))
	for _, name := range partitionNames {
		partitionID, err := tables.FindPartitionByName(tblInfo, name.L)
		if err != nil {
			return nil, errors.Trace(err)
		}
		ids = append(ids, GetPartitionAffinityGroupID(codec, tblInfo.ID, partitionID))
	}
	return ids, nil
}

// setAffinityPolicyInPD sets the balance policy of the affinity groups of a
// table in PD, which stores the policy only there.
func setAffinityPolicyInPD(jobCtx *jobContext, tblInfo *model.TableInfo, groupIDs []string, policy string) error {
	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = jobCtx.ctx
	}
	failpoint.InjectCall("beforeAffinityDDLPDOp")
	if err := jobCtx.affinityPDGate.lock(ctx); err != nil {
		return errors.Trace(err)
	}
	defer jobCtx.affinityPDGate.unlock()

	logutil.DDLLogger().Info("setting the balance policy of affinity groups in PD",
		zap.Int64("tableID", tblInfo.ID),
		zap.String("policy", policy),
		zap.Int("groupCount", len(groupIDs)))
	err := affinity.UpdateGroupPoliciesWithRetry(ctx, groupIDs, policy)
	switch errors.Cause(err) {
	case nil:
		return nil
	case affinity.ErrGroupNotFound:
		return errors.Annotatef(err, "an affinity group of table %s does not exist in PD, and ALTER TABLE ... AFFINITY = '%s' creates the missing groups",
			tblInfo.Name.O, tblInfo.Affinity.Level)
	case affinity.ErrPolicyNotSupported:
		return errors.Trace(err)
	default:
		return errors.Annotate(err, "failed to set the balance policy of affinity groups in PD")
	}
}

func deleteTableAffinityGroupsWithTimeout(jobCtx *jobContext, tblInfo *model.TableInfo, partitionDefs []model.PartitionDefinition) error {
	// Rollback and post-commit cleanup can run after the step context is canceled.
	ctx, cancel := context.WithTimeout(jobCtx.ctx, affinityCleanupTimeout)
	defer cancel()
	failpoint.InjectCall("beforeAffinityDDLPDOp")
	if err := jobCtx.affinityPDGate.lock(ctx); err != nil {
		return errors.Trace(err)
	}
	defer jobCtx.affinityPDGate.unlock()
	return deleteTableAffinityGroups(ctx, jobCtx.store.GetCodec(), tblInfo, partitionDefs)
}

func deleteTableAffinityGroups(ctx context.Context, codec tikv.Codec, tblInfo *model.TableInfo, partitionDefs []model.PartitionDefinition) error {
	groups, err := buildAffinityGroupDefinitions(codec, tblInfo, partitionDefs)
	if err != nil {
		return errors.Trace(err)
	}
	return affinity.DeleteGroupsWithRetry(ctx, collectAffinityGroupIDs(groups))
}

// partitionDefinitionsFromIDs returns an explicit list even when ids is empty.
// A nil list would select all of a table's partitions for affinity operations.
func partitionDefinitionsFromIDs(ids []int64) []model.PartitionDefinition {
	definitions := make([]model.PartitionDefinition, 0, len(ids))
	for _, id := range ids {
		definitions = append(definitions, model.PartitionDefinition{ID: id})
	}
	return definitions
}

func buildRetiredTableAffinityGroupIDs(codec tikv.Codec, affinityInfo *model.TableAffinityInfo, tableID int64, partitionIDs []int64) []string {
	if affinityInfo == nil || tableID == 0 {
		return nil
	}
	switch affinityInfo.Level {
	case ast.TableAffinityLevelTable:
		return []string{GetTableAffinityGroupID(codec, tableID)}
	case ast.TableAffinityLevelPartition:
		if len(partitionIDs) == 0 {
			return nil
		}
		ids := make([]string, 0, len(partitionIDs))
		for _, pid := range partitionIDs {
			ids = append(ids, GetPartitionAffinityGroupID(codec, tableID, pid))
		}
		slices.Sort(ids)
		return ids
	default:
		return nil
	}
}

func jobHistoryTableAffinity(job *model.Job) *model.TableAffinityInfo {
	if job == nil || job.BinlogInfo == nil || job.BinlogInfo.TableInfo == nil {
		return nil
	}
	return job.BinlogInfo.TableInfo.Affinity
}

func jobMayHaveRetiredAffinityGroups(job *model.Job) (bool, error) {
	if job == nil || job.IsCancelled() || job.IsRollbackDone() || job.IsRollingback() {
		return false, nil
	}
	switch job.Type {
	case model.ActionDropTable, model.ActionDropMaterializedView,
		model.ActionDropMaterializedViewLog, model.ActionDropMaterializedViewShadow,
		model.ActionTruncateTable:
		return jobHistoryTableAffinity(job) != nil, nil
	case model.ActionTruncateTablePartition:
		aff := jobHistoryTableAffinity(job)
		return aff != nil && aff.Level == ast.TableAffinityLevelPartition, nil
	case model.ActionMViewRefreshOutOfPlaceCutover:
		args, err := model.GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(job)
		if err != nil {
			return false, errors.Trace(err)
		}
		return args.OldMViewHasAffinity && args.OldMViewID != 0, nil
	case model.ActionDropSchema:
		args, err := model.GetFinishedDropSchemaArgs(job)
		if err != nil {
			return false, errors.Trace(err)
		}
		if args.HasAffinityTables != nil && !*args.HasAffinityTables {
			return false, nil
		}
		return len(args.AllDroppedTableIDs) > 0, nil
	default:
		return false, nil
	}
}

// ResolveRetiredAffinityGroupIDs returns the PD affinity group IDs retired by a
// finished DDL job. Single-table DDLs reconstruct group IDs directly from the
// job's table and partition IDs; DROP DATABASE skips PD when HasAffinityTables
// is explicitly false and otherwise queries PD once to filter groups in the
// current keyspace belonging to AllDroppedTableIDs.
func ResolveRetiredAffinityGroupIDs(ctx context.Context, codec tikv.Codec, job *model.Job) ([]string, error) {
	if job == nil || job.IsCancelled() || job.IsRollbackDone() || job.IsRollingback() {
		return nil, nil
	}
	switch job.Type {
	case model.ActionDropTable, model.ActionDropMaterializedView,
		model.ActionDropMaterializedViewLog, model.ActionDropMaterializedViewShadow:
		aff := jobHistoryTableAffinity(job)
		if aff == nil {
			return nil, nil
		}
		args, err := model.GetFinishedDropTableArgs(job)
		if err != nil {
			return nil, errors.Trace(err)
		}
		return buildRetiredTableAffinityGroupIDs(codec, aff, job.TableID, args.OldPartitionIDs), nil
	case model.ActionTruncateTable:
		aff := jobHistoryTableAffinity(job)
		if aff == nil {
			return nil, nil
		}
		args, err := model.GetFinishedTruncateTableArgs(job)
		if err != nil {
			return nil, errors.Trace(err)
		}
		return buildRetiredTableAffinityGroupIDs(codec, aff, job.TableID, args.OldPartitionIDs), nil
	case model.ActionTruncateTablePartition:
		aff := jobHistoryTableAffinity(job)
		if aff == nil || aff.Level != ast.TableAffinityLevelPartition {
			return nil, nil
		}
		args, err := model.GetFinishedTruncateTableArgs(job)
		if err != nil {
			return nil, errors.Trace(err)
		}
		return buildRetiredTableAffinityGroupIDs(codec, aff, job.TableID, args.OldPartitionIDs), nil
	case model.ActionMViewRefreshOutOfPlaceCutover:
		args, err := model.GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(job)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if !args.OldMViewHasAffinity || args.OldMViewID == 0 {
			return nil, nil
		}
		return []string{GetTableAffinityGroupID(codec, args.OldMViewID)}, nil
	case model.ActionDropSchema:
		args, err := model.GetFinishedDropSchemaArgs(job)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if (args.HasAffinityTables != nil && !*args.HasAffinityTables) || len(args.AllDroppedTableIDs) == 0 {
			return nil, nil
		}
		pdGroups, err := affinity.GetAllGroups(ctx)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if len(pdGroups) == 0 {
			return nil, nil
		}
		droppedIDs := make(map[int64]struct{}, len(args.AllDroppedTableIDs))
		for _, id := range args.AllDroppedTableIDs {
			droppedIDs[id] = struct{}{}
		}
		var ids []string
		for groupID := range pdGroups {
			tblID, partID, isPart, ok := ParseAffinityGroupID(codec, groupID)
			if !ok {
				continue
			}
			_, tblDropped := droppedIDs[tblID]
			_, partDropped := droppedIDs[partID]
			if tblDropped || (isPart && partDropped) {
				ids = append(ids, groupID)
			}
		}
		slices.Sort(ids)
		return ids, nil
	default:
		return nil, nil
	}
}

func allServersSupportGCAffinityGroups(ctx context.Context) bool {
	servers, err := infosync.GetAllServerInfo(ctx)
	if err != nil || len(servers) == 0 {
		return false
	}
	hasEligibleServer := false
	for _, server := range servers {
		if server == nil {
			return false
		}
		if server.IsAssumed() || server.IsDisableRPC() {
			continue
		}
		hasEligibleServer = true
		if !server.GCAffinityGroups {
			return false
		}
	}
	return hasEligibleServer
}

// cleanupRetiredAffinityGroupsForMixedCluster deletes retired affinity groups
// post-commit when any TiDB server in the cluster has not yet upgraded to
// support GC-based affinity cleanup, preventing an older GC leader from
// completing delete-range rows without removing their PD affinity groups.
func cleanupRetiredAffinityGroupsForMixedCluster(jobCtx *jobContext, job *model.Job) {
	cleanupRetiredAffinityGroupsWithCheck(jobCtx, job, allServersSupportGCAffinityGroups)
}

func cleanupRetiredAffinityGroupsWithCheck(jobCtx *jobContext, job *model.Job, allSupportedFn func(context.Context) bool) {
	mayHave, err := jobMayHaveRetiredAffinityGroups(job)
	if err != nil {
		logutil.DDLLogger().Warn("failed to inspect job args for post-commit affinity cleanup",
			zap.Int64("jobID", job.ID), zap.Error(err))
		return
	}
	if !mayHave {
		return
	}
	topoCtx, cancelTopo := context.WithTimeout(jobCtx.ctx, affinityCleanupTimeout)
	allSupported := allSupportedFn(topoCtx)
	cancelTopo()
	if allSupported {
		return
	}
	ctx, cancel := context.WithTimeout(jobCtx.ctx, affinityCleanupTimeout)
	defer cancel()
	failpoint.InjectCall("beforeAffinityDDLPDOp")
	if err := jobCtx.affinityPDGate.lock(ctx); err != nil {
		logutil.DDLLogger().Warn("failed to acquire affinity PD gate during rolling upgrade",
			zap.Int64("jobID", job.ID), zap.Error(err))
		return
	}
	defer jobCtx.affinityPDGate.unlock()
	groupIDs, err := ResolveRetiredAffinityGroupIDs(ctx, jobCtx.store.GetCodec(), job)
	if err != nil {
		if !affinity.IsUnsupportedError(err) {
			logutil.DDLLogger().Warn("failed to resolve retired affinity groups during rolling upgrade",
				zap.Int64("jobID", job.ID), zap.Error(err))
		}
		return
	}
	if err := affinity.DeleteGroupsWithRetry(ctx, groupIDs); err != nil {
		logutil.DDLLogger().Warn("failed to delete retired affinity groups during rolling upgrade",
			zap.Int64("jobID", job.ID), zap.Error(err))
	}
}

// BuildAffinityGroupDefinitionsForTest is exported for testing.
func BuildAffinityGroupDefinitionsForTest(
	codec tikv.Codec,
	tblInfo *model.TableInfo,
	partitionDefs []model.PartitionDefinition,
) (map[string][]pdhttp.AffinityGroupKeyRange, error) {
	return buildAffinityGroupDefinitions(codec, tblInfo, partitionDefs)
}

// createRecoveredTablesAffinityGroups ensures the affinity groups of the tables
// being recovered exist in PD, since dropped or truncated tables may lack their
// groups (for example after deletion on drop/truncate or PD-side group loss).
// Recovery rescues data that GC deletes soon, so a failure here does not cancel
// it. The tables are recovered without some of their groups, and the job returns
// a warning that names them, so the groups can be created again with ALTER TABLE
// ... AFFINITY. It runs after the checks that can cancel the recovery step, and
// creating groups is idempotent, so retrying the step is safe. If a retry is
// cancelled after an earlier attempt created groups, the groups are kept: the
// same table ID may be recovered by another job, whose groups they then are.
// A later recovery or ALTER TABLE ... AFFINITY of the table takes them over.
func createRecoveredTablesAffinityGroups(jobCtx *jobContext, job *model.Job, recoverInfos []*model.RecoverTableInfo) {
	failedTables := make([]string, 0, len(recoverInfos))
	var firstErr error
	for _, recoverInfo := range recoverInfos {
		if jobCtx.stepCtx != nil && jobCtx.stepCtx.Err() != nil {
			return
		}
		if recoverInfo.TableInfo.Affinity == nil {
			continue
		}
		var err error
		failpoint.InjectCall("beforeCreateRecoveredTableAffinityGroups", recoverInfo.TableInfo, &err)
		if err == nil {
			err = createTableAffinityGroupsInPD(jobCtx, recoverInfo.TableInfo)
		}
		if err == nil {
			// If the job is cancelled later, the groups are kept; the log tells
			// which job requested them.
			logutil.DDLLogger().Info("create affinity groups request of a recovered table succeeded",
				zap.Int64("jobID", job.ID), zap.Int64("tableID", recoverInfo.TableInfo.ID))
			continue
		}
		logutil.DDLLogger().Error("failed to create affinity groups of a recovered table",
			zap.Int64("jobID", job.ID), zap.Int64("tableID", recoverInfo.TableInfo.ID), zap.Error(err))
		failedTables = append(failedTables, recoverInfo.TableInfo.Name.O)
		if firstErr == nil {
			firstErr = err
		}
	}
	if len(failedTables) == 0 {
		// Drop the warning of an earlier attempt of this step.
		id := dbterror.ClassDDL.Synthesize(terror.CodeUnknown, "").ID()
		job.Mu.Lock()
		if job.ReorgMeta != nil {
			delete(job.ReorgMeta.Warnings, id)
			delete(job.ReorgMeta.WarningsCount, id)
		}
		job.Mu.Unlock()
		return
	}
	warn := dbterror.ClassDDL.Synthesize(terror.CodeUnknown, fmt.Sprintf(
		"failed to create affinity groups for recovered tables %s in job %d, run ALTER TABLE ... AFFINITY to create them again: %v",
		strings.Join(failedTables, ", "), job.ID, firstErr))
	job.Mu.Lock()
	if job.ReorgMeta == nil {
		job.ReorgMeta = &model.DDLReorgMeta{}
	}
	job.ReorgMeta.Warnings = map[errors.ErrorID]*terror.Error{warn.ID(): warn}
	job.ReorgMeta.WarningsCount = map[errors.ErrorID]int64{warn.ID(): 1}
	job.Mu.Unlock()
}

// expectedAffinityGroups returns the affinity group IDs that the table metadata
// in m expects, mapped to the name of the table that owns each group.
func expectedAffinityGroups(codec tikv.Codec, m meta.Reader) (map[string]string, error) {
	groups := make(map[string]string)
	err := m.IterDatabases(func(dbInfo *model.DBInfo) error {
		return m.IterTables(dbInfo.ID, func(tblInfo *model.TableInfo) error {
			if tblInfo.Affinity == nil {
				return nil
			}
			defs, err := buildAffinityGroupDefinitions(codec, tblInfo, nil)
			if err != nil {
				return err
			}
			for id := range defs {
				groups[id] = dbInfo.Name.O + "." + tblInfo.Name.O
			}
			return nil
		})
	})
	return groups, errors.Trace(err)
}

// checkFlashbackAffinityGroups rejects FLASHBACK CLUSTER when the affinity
// groups expected by the table metadata at the flashback point differ from the
// ones expected now. Flashback restores the metadata but not the groups in PD,
// so the two would no longer match. The comparison uses group IDs: changes
// to balance policies alone allow flashback and the policies stay in PD.
// A group created and deleted again in between does not block flashback,
// and groups that already drifted in PD are not detected.
func checkFlashbackAffinityGroups(codec tikv.Codec, flashbackMeta, currentMeta meta.Reader, flashbackTS string) error {
	before, err := expectedAffinityGroups(codec, flashbackMeta)
	if err != nil {
		return errors.Errorf("Get history affinity groups failed, can't do flashback: %v", err)
	}
	now, err := expectedAffinityGroups(codec, currentMeta)
	if err != nil {
		return errors.Trace(err)
	}
	for id, tbl := range before {
		if _, ok := now[id]; !ok {
			return errors.Errorf("Detected affinity changes of table %s during [%s, now), can't do flashback", tbl, flashbackTS)
		}
	}
	for id, tbl := range now {
		if _, ok := before[id]; !ok {
			return errors.Errorf("Detected affinity changes of table %s during [%s, now), can't do flashback", tbl, flashbackTS)
		}
	}
	return nil
}
