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

package importinto

import (
	"context"
	"path"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/dxf/operator"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort"
	"github.com/pingcap/tidb/pkg/ingestor/simplesst"
	tidbkv "github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/resourcemanager/pool/workerpool"
	"github.com/pingcap/tidb/pkg/resourcemanager/util"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	maxWaitDuration = 30 * time.Second
)

// encodeAndSortOperator is an operator that encodes and sorts data.
// this operator process data of a subtask, i.e. one engine, it contains a lot
// of data chunks, each chunk is a data file or part of it.
// we don't split into encode and sort operators of chunk level, we parallel
// them inside.
type encodeAndSortOperator struct {
	*operator.AsyncOperator[*importStepMinimalTask, workerpool.None]

	wctx      *workerpool.Context
	collector execute.Collector

	taskID, subtaskID  int64
	taskKeyspace       string
	tableImporter      *importer.TableImporter
	sharedVars         *SharedVars
	logger             *zap.Logger
	errCh              chan error
	indicesGenKV       map[int64]importer.GenKVIndex
	onDupKey               importer.OnDupKeyMode
	enableDirectIngest     bool
	streamDataDirectIngest bool
	store                  tidbkv.Storage
	directTSMu             sync.Mutex
	directTS               uint64
	streamIngestMu         sync.Mutex

	workersMu sync.Mutex
	workers   []*chunkWorker
}

var _ operator.Operator = (*encodeAndSortOperator)(nil)
var _ operator.WithSource[*importStepMinimalTask] = (*encodeAndSortOperator)(nil)
var _ operator.WithSink[workerpool.None] = (*encodeAndSortOperator)(nil)

func newEncodeAndSortOperator(
	wctx *workerpool.Context,
	executor *importStepExecutor,
	sharedVars *SharedVars,
	collector execute.Collector,
	subtaskID int64,
	concurrency int,
	singleSubtask bool,
) *encodeAndSortOperator {
	onDupKey := executor.taskMeta.Plan.GetOnDupKeyMode()
	canNextGenDirect := kerneltype.IsNextGen() &&
		executor.tableImporter.IsGlobalSort() &&
		concurrency >= 1 &&
		onDupKey == importer.OnDupKeyModeError &&
		executor.store != nil &&
		executor.tableImporter.Ingestor() != nil
	enableDirectIngest := canNextGenDirect && singleSubtask
	// For implicit _tidb_rowid tables, every chunk gets a strictly disjoint RowID range,
	// so DATA writers can stream-ingest every flushed batch directly to tikv-worker on
	// NextGen without ever spilling DATA KVs to cloud sort storage, regardless of table size.
	streamDataDirectIngest := canNextGenDirect &&
		executor.taskMeta.Plan.TableInfo != nil &&
		common.TableHasAutoRowID(executor.taskMeta.Plan.TableInfo)
	op := &encodeAndSortOperator{
		wctx:                   wctx,
		collector:              collector,
		taskID:                 executor.taskID,
		subtaskID:              subtaskID,
		taskKeyspace:           executor.taskMeta.Plan.Keyspace,
		tableImporter:          executor.tableImporter,
		sharedVars:             sharedVars,
		logger:                 executor.logger,
		errCh:                  make(chan error),
		indicesGenKV:           executor.indicesGenKV,
		onDupKey:               onDupKey,
		enableDirectIngest:     enableDirectIngest,
		streamDataDirectIngest: streamDataDirectIngest,
		store:                  executor.store,
	}
	pool := workerpool.NewWorkerPool(
		"encodeAndSortOperator",
		util.ImportInto,
		concurrency,
		func() workerpool.Worker[*importStepMinimalTask, workerpool.None] {
			w := newChunkWorker(wctx, op,
				executor.dataKVMemSizePerCon, executor.perIndexKVMemSizePerCon,
				executor.dataBlockSize, executor.indexBlockSize,
			)
			if op.enableDirectIngest {
				op.workersMu.Lock()
				op.workers = append(op.workers, w)
				op.workersMu.Unlock()
			}
			return w
		},
	)
	op.AsyncOperator = operator.NewAsyncOperator(wctx, pool)
	return op
}

func (op *encodeAndSortOperator) getDirectIngestTS(_ context.Context) (uint64, error) {
	op.directTSMu.Lock()
	defer op.directTSMu.Unlock()
	if op.directTS != 0 {
		return op.directTS, nil
	}
	ver, err := op.store.CurrentVersion(tidbkv.GlobalTxnScope)
	if err != nil {
		return 0, err
	}
	op.directTS = ver.Ver
	return op.directTS, nil
}

func (op *encodeAndSortOperator) abortUnclosedWriters() {
	op.workersMu.Lock()
	workers := op.workers
	op.workersMu.Unlock()
	for _, w := range workers {
		if w.dataWriter != nil {
			w.dataWriter.Writer().Abort()
		}
		if w.indexWriter != nil {
			for _, iw := range w.indexWriter.Writers() {
				iw.Abort()
			}
		}
	}
}

type directKVGroup struct {
	groupID  string
	writers  []*simplesst.Writer
	checkDup bool
	canDir   bool
	hasPend  bool
	eng      engineapi.Engine
}

func (op *encodeAndSortOperator) closeGroupFallback(ctx context.Context, writers []*simplesst.Writer) error {
	eg, gCtx := errgroup.WithContext(ctx)
	for _, w := range writers {
		eg.Go(func() error {
			return w.Close(gCtx)
		})
	}
	return eg.Wait()
}

// Close closes the operator and, when direct ingest is enabled on NextGen,
// ingests all in-memory KV groups directly (coalescing small multi-index tables
// into a single SST, or streaming large groups concurrently) with seamless cloud
// storage fallback per KV group if any worker spilled.
func (op *encodeAndSortOperator) Close() error {
	err := op.AsyncOperator.Close()
	if !op.enableDirectIngest {
		return err
	}
	defer op.abortUnclosedWriters()
	if err != nil || op.wctx.OperatorErr() != nil || op.wctx.Err() != nil {
		return err
	}

	op.workersMu.Lock()
	workers := op.workers
	op.workersMu.Unlock()

	dataWriters := make([]*simplesst.Writer, 0, len(workers))
	indexWriters := make(map[int64][]*simplesst.Writer)
	for _, w := range workers {
		if w.dataWriter != nil {
			dataWriters = append(dataWriters, w.dataWriter.Writer())
		}
		if w.indexWriter != nil {
			for indexID, iw := range w.indexWriter.Writers() {
				indexWriters[indexID] = append(indexWriters[indexID], iw)
			}
		}
	}

	groups := make([]directKVGroup, 0, 1+len(indexWriters))
	if len(dataWriters) > 0 {
		groups = append(groups, directKVGroup{
			groupID:  globalsort.DataKVGroup,
			writers:  dataWriters,
			checkDup: getOnDupForConflictedKV(op.onDupKey) == engineapi.OnDuplicateKeyError,
		})
	}
	for indexID, writers := range indexWriters {
		onDup, err := getOnDupForIndex(op.indicesGenKV, indexID, op.onDupKey)
		if err != nil {
			return err
		}
		groups = append(groups, directKVGroup{
			groupID:  path.Join("index", globalsort.IndexID2KVGroup(indexID)),
			writers:  writers,
			checkDup: onDup == engineapi.OnDuplicateKeyError,
		})
	}

	splitSize := int64(config.SplitRegionSize)
	splitKeys := int64(config.SplitRegionKeys)
	var (
		ts            uint64
		directEngines []engineapi.Engine
	)
	for i := range groups {
		g := &groups[i]
		g.canDir = true
		for _, w := range g.writers {
			if !w.CanDirectIngest() {
				g.canDir = false
				break
			}
			if w.HasPendingKVs() {
				g.hasPend = true
			}
		}
		if !g.canDir || !g.hasPend {
			continue
		}
		if ts == 0 {
			ts, err = op.getDirectIngestTS(op.wctx)
			if err != nil {
				return err
			}
		}
		g.eng = simplesst.NewMergedInMemEngine(g.groupID, g.writers, ts, g.checkDup, splitSize, splitKeys)
		if g.eng != nil {
			directEngines = append(directEngines, g.eng)
		}
	}

	// Coalesce all direct-ingestible KV groups (index/1 < index/2 < ... < data) into
	// a single IngestEngine call so region splitting happens once upfront before any
	// SST streams start (eliminating cross-group EpochNotMatch retries), while
	// LoadIngestData still streams > 32 MiB groups/sub-chunks concurrently to tikv-worker.
	if len(directEngines) > 1 {
		if concatEng := simplesst.NewConcatInMemEngine(strconv.FormatInt(op.subtaskID, 10), directEngines, ts); concatEng != nil {
			eg, gCtx := errgroup.WithContext(op.wctx)
			eg.Go(func() error {
				startTime := time.Now()
				if err := op.tableImporter.Ingestor().IngestEngine(gCtx, concatEng, splitSize, splitKeys); err != nil {
					return err
				}
				totalSize, totalCnt := concatEng.KVStatistics()
				op.logger.Info("direct ingest coalesced sorted kv from memory",
					zap.Int("kv-groups", len(directEngines)),
					zap.Int("workers", len(workers)),
					zap.Int64("bytes", totalSize),
					zap.Int64("kv-cnt", totalCnt),
					zap.Duration("ingest-time", time.Since(startTime)),
				)
				for i := range groups {
					if groups[i].canDir {
						for _, w := range groups[i].writers {
							w.MarkDirectIngested(gCtx)
						}
					}
				}
				return nil
			})
			for i := range groups {
				if !groups[i].canDir {
					g := &groups[i]
					eg.Go(func() error {
						return op.closeGroupFallback(gCtx, g.writers)
					})
				}
			}
			return eg.Wait()
		}
	}

	eg, gCtx := errgroup.WithContext(op.wctx)
	for i := range groups {
		g := &groups[i]
		if g.canDir && g.hasPend {
			eg.Go(func() error {
				if g.eng != nil {
					startTime := time.Now()
					if err := op.tableImporter.Ingestor().IngestEngine(gCtx, g.eng, splitSize, splitKeys); err != nil {
						return err
					}
					totalSize, totalCnt := g.eng.KVStatistics()
					op.logger.Info("direct ingest sorted kv from memory",
						zap.String("group", g.groupID),
						zap.Int("workers", len(g.writers)),
						zap.Int64("bytes", totalSize),
						zap.Int64("kv-cnt", totalCnt),
						zap.Duration("ingest-time", time.Since(startTime)),
					)
				}
				for _, w := range g.writers {
					w.MarkDirectIngested(gCtx)
				}
				return nil
			})
		} else {
			eg.Go(func() error {
				return op.closeGroupFallback(gCtx, g.writers)
			})
		}
	}
	return eg.Wait()
}

func (*encodeAndSortOperator) String() string {
	return "encodeAndSortOperator"
}

type chunkWorker struct {
	ctx context.Context
	op  *encodeAndSortOperator

	dataWriter  *simplesst.EngineWriter
	indexWriter *importer.IndexRouteWriter
}

func newChunkWorker(
	ctx context.Context,
	op *encodeAndSortOperator,
	dataKVMemSizePerCon, perIndexKVMemSizePerCon uint64,
	dataBlockSize, indexBlockSize int,
) *chunkWorker {
	w := &chunkWorker{
		ctx: ctx,
		op:  op,
	}
	if op.tableImporter.IsGlobalSort() {
		// in case on network partition, 2 nodes might run the same subtask.
		workerUUID := uuid.New().String()
		// sorted index kv storage path: /{taskID}/{subtaskID}/index/{indexID}/{workerID}
		indexWriterFn := func(indexID int64) (*simplesst.Writer, error) {
			onDup, err := getOnDupForIndex(op.indicesGenKV, indexID, op.onDupKey)
			if err != nil {
				return nil, err
			}
			builder := simplesst.NewWriterBuilder().
				SetOnCloseFunc(func(summary *simplesst.WriterSummary) {
					op.sharedVars.mergeIndexSummary(indexID, summary)
					op.sharedVars.indexKVFileCount.Add(int64(summary.KVFileCount))
				}).
				SetMemorySizeLimit(perIndexKVMemSizePerCon).
				SetBlockSize(indexBlockSize).
				SetOnDup(onDup).
				SetTiKVCodec(op.tableImporter.Ingestor().GetTiKVCodec())
			prefix := subtaskPrefix(op.taskID, op.subtaskID)
			// writer id for index: index/{indexID}/{workerID}
			writerID := path.Join("index", globalsort.IndexID2KVGroup(indexID), workerUUID)
			writer := builder.Build(op.sharedVars.globalSortStore, prefix, writerID)
			return writer, nil
		}

		// sorted data kv storage path: /{taskID}/{subtaskID}/data/{workerID}
		builder := simplesst.NewWriterBuilder().
			SetOnCloseFunc(func(summary *simplesst.WriterSummary) {
				op.sharedVars.mergeDataSummary(summary)
				op.sharedVars.dataKVFileCount.Add(int64(summary.KVFileCount))
			}).
			SetMemorySizeLimit(dataKVMemSizePerCon).
			SetBlockSize(dataBlockSize).
			SetOnDup(getOnDupForConflictedKV(op.onDupKey)).
			SetTiKVCodec(op.tableImporter.Ingestor().GetTiKVCodec())
		if op.streamDataDirectIngest {
			splitSize := int64(config.SplitRegionSize)
			splitKeys := int64(config.SplitRegionKeys)
			builder.SetStreamingDirectIngest(
				func(ingCtx context.Context, eng engineapi.Engine) error {
					op.streamIngestMu.Lock()
					defer op.streamIngestMu.Unlock()
					return op.tableImporter.Ingestor().IngestEngine(ingCtx, eng, splitSize, splitKeys)
				},
				op.getDirectIngestTS,
				splitSize,
				splitKeys,
			)
		}
		prefix := subtaskPrefix(op.taskID, op.subtaskID)
		// writer id for data: data/{workerID}
		writerID := path.Join(globalsort.DataKVGroup, workerUUID)
		writer := builder.Build(op.sharedVars.globalSortStore, prefix, writerID)
		w.dataWriter = simplesst.NewEngineWriter(writer)

		w.indexWriter = importer.NewIndexRouteWriter(op.logger, indexWriterFn)
	}
	return w
}

func (w *chunkWorker) HandleTask(task *importStepMinimalTask, _ func(workerpool.None)) error {
	// we don't use the input send function, it makes workflow more complex
	// we send result to errCh and handle it here.
	executor := newImportMinimalTaskExecutor(task)
	return executor.Run(w.ctx, w.dataWriter, w.indexWriter, w.op.collector)
}

func (w *chunkWorker) Close() error {
	if w.op.enableDirectIngest {
		if w.ctx.Err() != nil {
			return nil
		}
		var eg errgroup.Group
		if w.dataWriter != nil {
			eg.Go(func() error {
				return w.dataWriter.Writer().PrepareForDirectIngest()
			})
		}
		if w.indexWriter != nil {
			for _, iw := range w.indexWriter.Writers() {
				eg.Go(func() error {
					return iw.PrepareForDirectIngest()
				})
			}
		}
		return eg.Wait()
	}

	closeCtx := w.ctx
	if closeCtx.Err() != nil {
		// in case of context canceled, we need to create a new context to close writers.
		newCtx, cancel := context.WithTimeout(context.Background(), maxWaitDuration)
		closeCtx = newCtx
		defer cancel()
	}
	eg, gCtx := errgroup.WithContext(closeCtx)
	if w.dataWriter != nil {
		eg.Go(func() error {
			// Note: we cannot ignore close error as we're writing to S3/GCS or direct ingesting.
			if _, err := w.dataWriter.Close(gCtx); err != nil {
				return errors.Trace(err)
			}
			return nil
		})
	}
	if w.indexWriter != nil {
		eg.Go(func() error {
			if _, err := w.indexWriter.Close(gCtx); err != nil {
				return errors.Trace(err)
			}
			return nil
		})
	}
	return eg.Wait()
}

func subtaskPrefix(taskID, subtaskID int64) string {
	return path.Join(strconv.Itoa(int(taskID)), strconv.Itoa(int(subtaskID)))
}

func getWriterMemorySizeLimit(resource *proto.StepResource, plan *importer.Plan) (
	dataKVMemSizePerCon, perIndexKVMemSizePerCon uint64) {
	indexKVGroupCnt := importer.GetNumOfIndexGenKV(plan.DesiredTableInfo)
	memPerCon := resource.MemoryPerCore()
	// we use writerMemBudgetRatio of available memory per core for the writer,
	// and the remaining memory for encoding and other stuffs.
	// Then we divide those memory into indexKVGroupCnt + 3 shares, data KV writer
	// takes 3 shares, and each index KV writer takes 1 share.
	// suppose we have memPerCon = 2G
	// 	| indexKVGroupCnt | data/per-index writer |
	// 	| :-------------- | :-------------------- |
	// 	| 0               | 1GiB/0                |
	// 	| 1               | 768/256 MiB           |
	// 	| 5               | 384/128 MiB           |
	// 	| 13              | 192/64 MiB            |
	memPerShare := float64(memPerCon) * writerMemBudgetRatio / float64(indexKVGroupCnt+3)
	return uint64(memPerShare * 3), uint64(memPerShare)
}
