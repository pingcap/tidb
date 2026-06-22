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
	"encoding/json"
	stderrors "errors"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/disttask/framework/proto"
	diststorage "github.com/pingcap/tidb/pkg/disttask/framework/storage"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/remote"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/tikvapi"
	"github.com/tikv/client-go/v2/tikv"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	spfreshLifecycleFanoutLimit = 8
)

type spfreshWorkerTargets struct {
	clusterID   uint64
	keyspaceID  uint32
	workerAddrs []string
}

var resolveSPFreshWorkerTargets = func(ctx context.Context, store kv.Storage) (spfreshWorkerTargets, error) {
	if store == nil {
		return spfreshWorkerTargets{}, errors.New("SPFresh lifecycle requires job context store")
	}
	tikvStore, ok := store.(tikv.Storage)
	if !ok {
		return spfreshWorkerTargets{}, errors.New("SPFresh lifecycle requires TiKV storage")
	}
	cfg := config.GetGlobalConfig()
	endpoints, err := tikvapi.NormalizeEndpoints(cfg.TiKVAPIServiceAddrs, true)
	if err != nil {
		return spfreshWorkerTargets{}, err
	}
	return spfreshWorkerTargets{
		clusterID:   tikvStore.GetRegionCache().PDClient().GetClusterID(ctx),
		keyspaceID:  uint32(store.GetCodec().GetKeyspaceID()),
		workerAddrs: endpoints,
	}, nil
}

func selectSPFreshBootstrapOwner(targets spfreshWorkerTargets, tbInfo *model.TableInfo, indexIDs []int64) (string, error) {
	if tbInfo == nil {
		return "", errors.New("SPFresh bootstrap requires table info")
	}
	taskID := spfreshBootstrapTaskID(targets.keyspaceID, tbInfo.ID, indexIDs)
	return tikvapi.SelectRendezvousEndpoint(taskID, targets.workerAddrs)
}

func selectSPFreshBootstrapOwnerForTable(store kv.Storage, tbInfo *model.TableInfo, indexIDs []int64) (string, error) {
	endpoints, err := tikvapi.NormalizeEndpoints(config.GetGlobalConfig().TiKVAPIServiceAddrs, true)
	if err != nil {
		return "", err
	}
	var keyspaceID uint32
	if store != nil {
		keyspaceID = uint32(store.GetCodec().GetKeyspaceID())
	}
	targets := spfreshWorkerTargets{
		keyspaceID:  keyspaceID,
		workerAddrs: endpoints,
	}
	return selectSPFreshBootstrapOwner(targets, tbInfo, indexIDs)
}

func spfreshBootstrapTaskID(keyspaceID uint32, tableID int64, indexIDs []int64) string {
	sortedIndexIDs := append([]int64(nil), indexIDs...)
	sort.Slice(sortedIndexIDs, func(i, j int) bool {
		return sortedIndexIDs[i] < sortedIndexIDs[j]
	})

	var b strings.Builder
	fmt.Fprintf(&b, "spfresh-bootstrap-%d-%d", keyspaceID, tableID)
	for _, indexID := range sortedIndexIDs {
		fmt.Fprintf(&b, "-%d", indexID)
	}
	return b.String()
}

type spfreshLifecycleEndpointError struct {
	operation  string
	endpoint   string
	statusCode int
	body       string
	err        error
}

func (e spfreshLifecycleEndpointError) Error() string {
	msg := fmt.Sprintf("spfresh %s failed on %s", e.operation, e.endpoint)
	if e.statusCode != 0 {
		msg += fmt.Sprintf(": http %d", e.statusCode)
	}
	if e.body != "" {
		msg += fmt.Sprintf(": %s", e.body)
	}
	if e.err != nil && e.body == "" {
		msg += fmt.Sprintf(": %v", e.err)
	}
	return msg
}

func newSPFreshLifecycleEndpointError(operation, endpoint string, err error) error {
	endpointErr := spfreshLifecycleEndpointError{
		operation: operation,
		endpoint:  endpoint,
		err:       err,
	}
	var controlErr *remote.SPFreshControlRequestError
	if stderrors.As(err, &controlErr) {
		endpointErr.statusCode = controlErr.StatusCode
		endpointErr.body = controlErr.Body
	}
	return endpointErr
}

func aggregateSPFreshLifecycleErrors(operation string, errs []error) error {
	var messages []string
	for _, err := range errs {
		if err == nil {
			continue
		}
		messages = append(messages, err.Error())
	}
	if len(messages) == 0 {
		return nil
	}
	return errors.Errorf("spfresh %s failed on %d endpoint(s): %s", operation, len(messages), strings.Join(messages, "; "))
}

func fanOutSPFreshLifecycle(
	targets spfreshWorkerTargets,
	operation string,
	fn func(endpoint string) error,
) error {
	if len(targets.workerAddrs) == 0 {
		return errors.Errorf("spfresh %s requires TiKV API service endpoints", operation)
	}
	limit := min(len(targets.workerAddrs), spfreshLifecycleFanoutLimit)
	errs := make([]error, len(targets.workerAddrs))
	var g errgroup.Group
	g.SetLimit(limit)
	for i, endpoint := range targets.workerAddrs {
		i, endpoint := i, endpoint
		g.Go(func() error {
			if err := fn(endpoint); err != nil {
				errs[i] = newSPFreshLifecycleEndpointError(operation, endpoint, err)
			}
			return nil
		})
	}
	_ = g.Wait()
	return aggregateSPFreshLifecycleErrors(operation, errs)
}

func resolveSPFreshClusterID(ctx context.Context, store kv.Storage) (uint64, error) {
	if store == nil {
		return 0, errors.New("SPFresh cleanup requires job context store")
	}
	tikvStore, ok := store.(tikv.Storage)
	if !ok {
		return 0, errors.New("SPFresh cleanup requires TiKV storage")
	}
	return tikvStore.GetRegionCache().PDClient().GetClusterID(ctx), nil
}

func spfreshBackfillTaskKey(job *model.Job) string {
	taskKey := fmt.Sprintf("ddl/%s/%d", proto.Backfill, job.ID)
	if job.MultiSchemaInfo != nil {
		taskKey = fmt.Sprintf("%s/%d", taskKey, job.MultiSchemaInfo.Seq)
	}
	return taskKey
}

func loadSPFreshBuildRoutePlanForJob(ctx context.Context, job *model.Job) (*backend.SPFreshBuildRoutePlan, error) {
	if job == nil {
		return nil, nil
	}
	taskManager, err := diststorage.GetTaskManager()
	if err != nil {
		return nil, err
	}
	taskKey := spfreshBackfillTaskKey(job)
	task, err := taskManager.GetTaskByKeyWithHistory(ctx, taskKey)
	if err != nil {
		if stderrors.Is(err, diststorage.ErrTaskNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if task == nil || len(task.Meta) == 0 {
		return nil, nil
	}
	var taskMeta BackfillTaskMeta
	if err := json.Unmarshal(task.Meta, &taskMeta); err != nil {
		return nil, err
	}
	return taskMeta.SPFreshBuildRoutePlan, nil
}

func cleanupSPFreshBuildTasksByRoutePlan(
	ctx context.Context,
	httpClient *http.Client,
	clusterID uint64,
	routePlan *backend.SPFreshBuildRoutePlan,
	logger *zap.Logger,
) {
	if routePlan == nil {
		return
	}
	if err := routePlan.Validate(); err != nil {
		logger.Warn("skip SPFresh build task cleanup for invalid route plan",
			zap.Error(err))
		return
	}
	taskIDPrefix := routePlan.IndexBuildID + "-endpoint-"
	targets := spfreshWorkerTargets{
		clusterID:   clusterID,
		workerAddrs: routePlan.OwnerEndpoints,
	}
	if err := fanOutSPFreshLifecycle(targets, "build shard cleanup", func(workerAddr string) error {
		return remote.DeleteSPFreshBuildTasksByPrefix(ctx, httpClient, workerAddr, clusterID, taskIDPrefix)
	}); err != nil {
		logger.Warn("best-effort SPFresh build shard cleanup failed",
			zap.String("indexBuildID", routePlan.IndexBuildID),
			zap.String("taskIDPrefix", taskIDPrefix),
			zap.Error(err))
	}
}

func cleanupSPFreshBuildTasksForRollback(ctx context.Context, store kv.Storage, job *model.Job, logger *zap.Logger) {
	if job == nil {
		return
	}
	routePlan, err := loadSPFreshBuildRoutePlanForJob(ctx, job)
	if err != nil {
		logger.Warn("load SPFresh build route plan for rollback cleanup failed",
			zap.Int64("jobID", job.ID),
			zap.Error(err))
		return
	}
	if routePlan == nil {
		return
	}
	clusterID, err := resolveSPFreshClusterID(ctx, store)
	if err != nil {
		logger.Warn("resolve SPFresh cluster ID for rollback cleanup failed",
			zap.Int64("jobID", job.ID),
			zap.Error(err))
		return
	}
	cleanupSPFreshBuildTasksByRoutePlan(ctx, util.InternalHTTPClient(), clusterID, routePlan, logger)
}

func cleanupSPFreshBuildTasksForCompletedBackfill(ctx context.Context, store kv.Storage, taskMeta *BackfillTaskMeta, logger *zap.Logger) {
	if taskMeta == nil || taskMeta.SPFreshBuildRoutePlan == nil {
		return
	}
	clusterID, err := resolveSPFreshClusterID(ctx, store)
	if err != nil {
		logger.Warn("resolve SPFresh cluster ID for completed build cleanup failed",
			zap.Int64("jobID", taskMeta.Job.ID),
			zap.Error(err))
		return
	}
	cleanupSPFreshBuildTasksByRoutePlan(ctx, util.InternalHTTPClient(), clusterID, taskMeta.SPFreshBuildRoutePlan, logger)
}

func isSPFreshVectorIndex(idxInfo *model.IndexInfo) bool {
	return idxInfo != nil &&
		idxInfo.Tp == pmodel.IndexTypeSPFresh &&
		idxInfo.IsSPFreshIndex()
}

func collectSPFreshIndexIDsFromIndexInfos(idxInfos []*model.IndexInfo) []int64 {
	indexIDs := make([]int64, 0, len(idxInfos))
	for _, idxInfo := range idxInfos {
		if !isSPFreshVectorIndex(idxInfo) {
			continue
		}
		indexIDs = append(indexIDs, idxInfo.ID)
	}
	return indexIDs
}

func rejectRecoverSPFreshVectorIndexes(tbInfos ...*model.TableInfo) error {
	for _, tbInfo := range tbInfos {
		indexIDs := collectInlineSPFreshVectorIndexes(tbInfo)
		if len(indexIDs) > 0 {
			return dbterror.ErrUnsupportedIndexType.FastGen("recover/flashback table or schema with SPFresh vector index is not supported")
		}
	}
	return nil
}

func rejectRecoverSPFreshVectorIndexesFromRecoverInfos(recoverInfos []*model.RecoverTableInfo) error {
	for _, recoverInfo := range recoverInfos {
		if recoverInfo == nil {
			continue
		}
		if err := rejectRecoverSPFreshVectorIndexes(recoverInfo.TableInfo); err != nil {
			return err
		}
	}
	return nil
}

func teardownSPFreshIndexesByID(
	ctx context.Context,
	store kv.Storage,
	tableID int64,
	indexIDs []int64,
) error {
	if len(indexIDs) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	targets, err := resolveSPFreshWorkerTargets(ctx, store)
	if err != nil {
		return err
	}
	return fanOutSPFreshLifecycle(targets, "teardown", func(workerAddr string) error {
		httpClient := util.InternalHTTPClient()
		for _, indexID := range indexIDs {
			if err := remote.TeardownSPFreshIndex(
				ctx,
				httpClient,
				workerAddr,
				targets.clusterID,
				targets.keyspaceID,
				tableID,
				indexID,
			); err != nil {
				return err
			}
		}
		return nil
	})
}

func teardownSPFreshIndexesForTable(
	ctx context.Context,
	store kv.Storage,
	tbInfo *model.TableInfo,
) error {
	if tbInfo == nil {
		return errors.New("SPFresh teardown requires table info")
	}
	indexIDs := collectInlineSPFreshVectorIndexes(tbInfo)
	return teardownSPFreshIndexesByID(ctx, store, tbInfo.ID, indexIDs)
}

func bootstrapSPFreshIndexesForTruncatedTable(
	ctx context.Context,
	store kv.Storage,
	tbInfo *model.TableInfo,
	job *model.Job,
) error {
	indexIDs := collectInlineSPFreshVectorIndexes(tbInfo)
	if len(indexIDs) == 0 {
		return nil
	}
	job = prepareSPFreshBootstrapJob(job)
	if job == nil {
		return errors.New("truncate table SPFresh bootstrap requires job metadata")
	}
	if !config.EnableRemoteBackend() {
		return dbterror.ErrUnsupportedIndexType.FastGen("SPFresh vector index requires remote backend; set tikv-api-service-addrs")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	workerAddr, err := selectSPFreshBootstrapOwnerForTable(store, tbInfo, indexIDs)
	if err != nil {
		return errors.Trace(err)
	}
	return errors.Trace(bootstrapSPFreshReadyIndexes(
		ctx,
		store,
		workerAddr,
		tbInfo,
		indexIDs,
		job.RealStartTS,
	))
}

func cleanupTruncatedTableOldSPFreshIndexes(
	ctx context.Context,
	store kv.Storage,
	oldTableID int64,
	newTblInfo *model.TableInfo,
) error {
	if newTblInfo == nil {
		return errors.New("truncate table SPFresh cleanup requires new table info")
	}
	indexIDs := collectInlineSPFreshVectorIndexes(newTblInfo)
	if len(indexIDs) == 0 {
		return nil
	}
	oldTblInfo := newTblInfo.Clone()
	oldTblInfo.ID = oldTableID
	return teardownSPFreshIndexesForTable(ctx, store, oldTblInfo)
}
