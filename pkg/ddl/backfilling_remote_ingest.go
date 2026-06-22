// Copyright 2023 PingCAP, Inc.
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
	"net/http"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl/ingest"
	"github.com/pingcap/tidb/pkg/disttask/framework/proto"
	"github.com/pingcap/tidb/pkg/disttask/framework/taskexecutor"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/remote"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/tikvapi"
	"github.com/tikv/client-go/v2/tikv"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const spfreshBuildCoordinatorConcurrency = 8

type remoteIngestExecutor struct {
	taskexecutor.BaseStepExecutor

	job      *model.Job
	indexes  []*model.IndexInfo
	indexIDs []int64
	uniques  []bool
	ptbl     table.PhysicalTable
	bcGetter func(context.Context) (ingest.BackendCtx, error)

	store                 kv.Storage
	httpClient            *http.Client
	spfreshRoutePlan      *backend.SPFreshBuildRoutePlan
	resolveWorkerTargets  func(context.Context, kv.Storage) (spfreshWorkerTargets, error)
	bootstrapEmptySPFresh func(context.Context, kv.Storage, *model.TableInfo, *model.Job, []int64, uint64, *zap.Logger) error
}

type remoteIngestExecutorOption func(*remoteIngestExecutor)

func newRemoteIngestExecutor(
	job *model.Job,
	indexes []*model.IndexInfo,
	ptbl table.PhysicalTable,
	bcGetter func(context.Context) (ingest.BackendCtx, error),
	opts ...remoteIngestExecutorOption,
) (*remoteIngestExecutor, error) {
	indexIDs := make([]int64, 0, len(indexes))
	uniques := make([]bool, 0, len(indexes))
	for _, index := range indexes {
		indexIDs = append(indexIDs, index.ID)
		uniques = append(uniques, index.Unique)
	}
	exec := &remoteIngestExecutor{
		job:                   job,
		indexes:               append([]*model.IndexInfo(nil), indexes...),
		indexIDs:              indexIDs,
		uniques:               uniques,
		ptbl:                  ptbl,
		bcGetter:              bcGetter,
		httpClient:            util.InternalHTTPClient(),
		resolveWorkerTargets:  resolveSPFreshWorkerTargets,
		bootstrapEmptySPFresh: bootstrapEmptySPFreshIndexes,
	}
	for _, opt := range opts {
		opt(exec)
	}
	return exec, nil
}

func withSPFreshBuildCoordinator(store kv.Storage) remoteIngestExecutorOption {
	return func(r *remoteIngestExecutor) {
		r.store = store
	}
}

func withSPFreshBuildCoordinatorHTTPClient(httpClient *http.Client) remoteIngestExecutorOption {
	return func(r *remoteIngestExecutor) {
		r.httpClient = httpClient
	}
}

func withSPFreshBuildRoutePlan(routePlan *backend.SPFreshBuildRoutePlan) remoteIngestExecutorOption {
	return func(r *remoteIngestExecutor) {
		r.spfreshRoutePlan = routePlan.Clone()
	}
}

func (r *remoteIngestExecutor) Init(_ context.Context) error {
	logutil.BgLogger().Info("remote ingest executor init subtask exec env",
		zap.String("category", "ddl"),
		zap.Int64("jobID", r.job.ID))
	return nil
}

func (r *remoteIngestExecutor) RunSubtask(ctx context.Context, subtask *proto.Subtask) error {
	logutil.BgLogger().Info("remote ingest executor run subtask",
		zap.String("category", "ddl"),
		zap.Int64("jobID", r.job.ID))

	if subtask != nil && len(subtask.Meta) > 0 {
		sm, err := decodeBackfillSubTaskMeta(ctx, "", subtask.Meta)
		if err != nil {
			return err
		}
		if sm.SPFreshBuildRead != nil {
			if _, err := singleSPFreshReadIndex(r.indexes); err != nil {
				return err
			}
			return r.runSPFreshBuildCoordinator(ctx, sm.SPFreshBuildRead)
		}
	}

	bc, err := r.bcGetter(ctx)
	if err != nil {
		return err
	}
	defer bc.Close()

	if _, err = bc.Register(r.indexIDs, r.uniques, r.ptbl); err != nil {
		logutil.BgLogger().Error("cannot register remote ingest engines",
			zap.Error(err),
			zap.Int64("jobID", r.job.ID),
			zap.Int64s("indexIDs", r.indexIDs))
		return err
	}

	if err = bc.Ingest(ctx); err != nil {
		_ = bc.FinishAndUnregisterEngines(ingest.OptCleanData)
		return err
	}
	return bc.FinishAndUnregisterEngines(ingest.OptCleanData | ingest.OptCheckDup)
}

func (r *remoteIngestExecutor) runSPFreshBuildCoordinator(ctx context.Context, readRef *SPFreshBuildReadRef) error {
	if readRef == nil {
		return errors.New("SPFresh routed read-index metadata is missing")
	}
	if readRef.IndexBuildID == "" {
		return errors.New("SPFresh routed read-index metadata has empty index build ID")
	}
	targets, err := r.spfreshBuildWorkerTargets(ctx)
	if err != nil {
		return err
	}
	shards := cloneSPFreshBuildShardOwners(readRef.BuildShards)
	if len(shards) == 0 {
		if readRef.PutChunks != 0 || readRef.PutBytes != 0 {
			return errors.Errorf(
				"SPFresh build %s has read-index PUT output (%d chunks, %d bytes) but no shard owners",
				readRef.IndexBuildID, readRef.PutChunks, readRef.PutBytes,
			)
		}
		return r.bootstrapEmptySPFreshBuild(ctx, targets, readRef)
	}
	if r.spfreshRoutePlan != nil {
		shards, err = r.spfreshRoutePlan.AllBuildShardOwners()
		if err != nil {
			return err
		}
	}

	if err := r.sealSPFreshBuildShards(ctx, targets.clusterID, shards); err != nil {
		return err
	}

	return r.commitSPFreshBuildReady(ctx, targets, remote.SPFreshBuildCommitRequest{
		BuildID:        readRef.IndexBuildID,
		KeyspaceID:     readRef.KeyspaceID,
		TableID:        readRef.PhysicalTableID,
		IndexID:        readRef.IndexID,
		BaseSnapshotTS: readRef.BaseSnapshotTS,
	})
}

func (r *remoteIngestExecutor) commitSPFreshBuildReady(
	ctx context.Context,
	targets spfreshWorkerTargets,
	req remote.SPFreshBuildCommitRequest,
) error {
	commitEndpoints, err := spfreshCommitEndpointOrder(req.BuildID, targets.workerAddrs)
	if err != nil {
		return err
	}
	var lastErr error
	for i, endpoint := range commitEndpoints {
		err := remote.CommitSPFreshBuildReadyOnce(ctx, r.httpClient, endpoint, targets.clusterID, req)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return err
		}
		if !remote.IsRetryableSPFreshBuildCommitError(err) {
			return err
		}
		lastErr = err
		if i == len(commitEndpoints)-1 {
			break
		}
		logutil.BgLogger().Warn("retry routed SPFresh build commit on another worker",
			zap.String("buildID", req.BuildID),
			zap.String("failedWorker", endpoint),
			zap.Error(err))
	}
	return lastErr
}

func spfreshCommitEndpointOrder(commitTaskID string, endpoints []string) ([]string, error) {
	selected, err := tikvapi.SelectRendezvousEndpoint(commitTaskID, endpoints)
	if err != nil {
		return nil, err
	}
	ordered := make([]string, 0, len(endpoints))
	ordered = append(ordered, selected)
	seen := map[string]struct{}{selected: {}}
	for _, endpoint := range endpoints {
		if _, ok := seen[endpoint]; ok {
			continue
		}
		ordered = append(ordered, endpoint)
		seen[endpoint] = struct{}{}
	}
	return ordered, nil
}

func (r *remoteIngestExecutor) spfreshBuildWorkerTargets(ctx context.Context) (spfreshWorkerTargets, error) {
	if r.spfreshRoutePlan == nil {
		return r.resolveWorkerTargets(ctx, r.store)
	}
	if err := r.spfreshRoutePlan.Validate(); err != nil {
		return spfreshWorkerTargets{}, err
	}
	if r.store == nil {
		return spfreshWorkerTargets{}, errors.New("SPFresh build route plan requires KV storage")
	}
	tikvStore, ok := r.store.(tikv.Storage)
	if !ok {
		return spfreshWorkerTargets{}, errors.New("SPFresh build route plan requires TiKV storage")
	}
	keyspaceID := uint32(r.store.GetCodec().GetKeyspaceID())
	if keyspaceID != r.spfreshRoutePlan.KeyspaceID {
		return spfreshWorkerTargets{}, errors.Errorf("SPFresh build route plan keyspace %d does not match store keyspace %d", r.spfreshRoutePlan.KeyspaceID, keyspaceID)
	}
	return spfreshWorkerTargets{
		clusterID:   tikvStore.GetRegionCache().PDClient().GetClusterID(ctx),
		keyspaceID:  keyspaceID,
		workerAddrs: append([]string(nil), r.spfreshRoutePlan.OwnerEndpoints...),
	}, nil
}

func (r *remoteIngestExecutor) bootstrapEmptySPFreshBuild(ctx context.Context, targets spfreshWorkerTargets, readRef *SPFreshBuildReadRef) error {
	if r.ptbl == nil {
		return errors.Errorf("SPFresh build %s has zero shards and cannot bootstrap Ready metadata without table metadata", readRef.IndexBuildID)
	}
	if r.store == nil {
		return errors.Errorf("SPFresh build %s has zero shards and cannot bootstrap Ready metadata without KV storage", readRef.IndexBuildID)
	}
	if r.spfreshRoutePlan != nil {
		indexIDs := []int64{readRef.IndexID}
		workerAddr, err := selectSPFreshBootstrapOwner(targets, r.ptbl.Meta(), indexIDs)
		if err != nil {
			return err
		}
		return bootstrapSPFreshReadyIndexes(ctx, r.store, workerAddr, r.ptbl.Meta(), indexIDs, readRef.BaseSnapshotTS)
	}
	return r.bootstrapEmptySPFresh(
		ctx,
		r.store,
		r.ptbl.Meta(),
		r.job,
		[]int64{readRef.IndexID},
		readRef.BaseSnapshotTS,
		logutil.BgLogger(),
	)
}

func (r *remoteIngestExecutor) sealSPFreshBuildShards(ctx context.Context, clusterID uint64, shards []SPFreshBuildShardOwner) error {
	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(min(len(shards), spfreshBuildCoordinatorConcurrency))
	for _, shard := range shards {
		shard := shard
		g.Go(func() error {
			return remote.SealSPFreshBuildShard(gCtx, r.httpClient, shard.Owner, clusterID, shard.BuildShardID)
		})
	}
	return g.Wait()
}

func (r *remoteIngestExecutor) Cleanup(ctx context.Context) error {
	logutil.Logger(ctx).Info("remote ingest executor cleanup subtask exec env",
		zap.String("category", "ddl"),
		zap.Int64("jobID", r.job.ID))
	return nil
}
