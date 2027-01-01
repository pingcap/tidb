// Copyright 2022 PingCAP, Inc.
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
	"encoding/hex"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	driver "github.com/pingcap/tidb/pkg/store/driver/txn"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	kvutil "github.com/tikv/client-go/v2/util"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func batchCheckTemporaryUniqueKey(
	txn kv.Transaction,
	tbl table.Table,
	currentIndex *model.IndexInfo,
	originIdxKeys []kv.Key,
	idxRecords []*temporaryIndexRecord,
) error {
	if !currentIndex.Unique {
		// non-unique key need no check, just overwrite it,
		// because in most case, backfilling indices is not exists.
		return nil
	}

	batchVals, err := kv.BatchGetValue(context.Background(), txn, originIdxKeys)
	if err != nil {
		return errors.Trace(err)
	}

	for i, key := range originIdxKeys {
		keyStr := string(key)
		if val, found := batchVals[keyStr]; found {
			// Found a value in the original index key.
			matchDeleted, err := checkTempIndexKey(txn, idxRecords[i], val, tbl, currentIndex.HasIncludeColumns())
			if err != nil {
				if kv.ErrKeyExists.Equal(err) {
					return driver.ExtractKeyExistsErrFromIndex(key, val, tbl.Meta(), currentIndex.ID)
				}
				return errors.Trace(err)
			}
			if matchDeleted {
				// Delete from batchVals to prevent false-positive duplicate detection.
				delete(batchVals, keyStr)
			}
		} else if idxRecords[i].distinct {
			// The keys in w.batchCheckKeys also maybe duplicate,
			// so we need to backfill the not found key into `batchVals` map.
			batchVals[keyStr] = idxRecords[i].vals
		}
	}
	return nil
}

// checkTempIndexKey determines whether there is a duplicated index key entry according to value of temp index.
// For non-delete temp record, if the index values mismatch, it is duplicated.
// For delete temp record, we decode the handle from the origin index value and temp index value.
//   - if the handles match, we can delete the index key.
//   - otherwise, we further check if the row exists in the table.
func checkTempIndexKey(txn kv.Transaction, tmpRec *temporaryIndexRecord, originIdxVal []byte, tblInfo table.Table, hasInclude bool) (matchDelete bool, err error) {
	if !tmpRec.delete {
		if tmpRec.distinct && !bytes.Equal(originIdxVal, tmpRec.vals) {
			if !hasInclude {
				return false, kv.ErrKeyExists
			}
			// The value also has the included columns. It changes when they are updated, although
			// the entry still belongs to the same row.
			originHandle, err := tablecodec.DecodeHandleInIndexValue(originIdxVal)
			if err != nil {
				return false, errors.Trace(err)
			}
			newHandle, err := tablecodec.DecodeHandleInIndexValue(tmpRec.vals)
			if err != nil {
				return false, errors.Trace(err)
			}
			if !originHandle.Equal(newHandle) {
				return false, kv.ErrKeyExists
			}
			// Overwrite it with the latest values.
			return false, nil
		}
		// The key has been found in the original index, skip merging it.
		tmpRec.skip = true
		return false, nil
	}
	// Delete operation.
	distinct := tablecodec.IndexKVIsUnique(originIdxVal)
	if !distinct {
		// For non-distinct key, it is consist of a null value and the handle.
		// Same as the non-unique indexes, replay the delete operation on non-distinct keys.
		return false, nil
	}
	// For distinct index key values, prevent deleting an unexpected index KV in original index.
	hdInVal, err := tablecodec.DecodeHandleInIndexValue(originIdxVal)
	if err != nil {
		return false, errors.Trace(err)
	}
	if !tmpRec.handle.Equal(hdInVal) {
		// The inequality means multiple modifications happened in the same key.
		// We use the handle in origin index value to check if the row exists.
		rowKey := tablecodec.EncodeRecordKey(tblInfo.RecordPrefix(), hdInVal)
		_, err := txn.Get(context.Background(), rowKey)
		if err != nil {
			if kv.IsErrNotFound(err) {
				// The row is deleted, so we can merge the delete operation to the origin index.
				tmpRec.skip = false
				return false, nil
			}
			// Unexpected errors.
			return false, errors.Trace(err)
		}
		// Don't delete the index key if the row exists.
		tmpRec.skip = true
		return false, nil
	}
	return true, nil
}

// temporaryIndexRecord is the record information of an index.
type temporaryIndexRecord struct {
	vals     []byte
	skip     bool // skip indicates that the index key is already exists, we should not add it.
	delete   bool
	unique   bool
	distinct bool
	handle   kv.Handle
}

type mergeIndexWorker struct {
	*backfillCtx

	indexes []table.Index

	buffers      *tempIdxBuffers
	currentIndex *model.IndexInfo
}

func newMergeTempIndexWorker(bfCtx *backfillCtx, t table.PhysicalTable, elements []*meta.Element) (*mergeIndexWorker, error) {
	allIndexes := make([]table.Index, 0, len(elements))
	for _, elem := range elements {
		indexInfo := model.FindIndexInfoByID(t.Meta().Indices, elem.ID)
		index, err := tables.NewIndex(t.GetPhysicalID(), t.Meta(), indexInfo)
		if err != nil {
			return nil, err
		}
		allIndexes = append(allIndexes, index)
	}

	return &mergeIndexWorker{
		backfillCtx: bfCtx,
		indexes:     allIndexes,
		buffers:     newTempIdxBuffers(bfCtx.batchCnt),
	}, nil
}

// BackfillData merge temp index data in txn.
func (w *mergeIndexWorker) BackfillData(ctx context.Context, taskRange reorgBackfillTask) (taskCtx backfillTaskContext, errInTxn error) {
	idx, err := findIndexInfoByDecodingKey(w.indexes, taskRange.startKey)
	if err != nil {
		return taskCtx, err
	}
	w.currentIndex = idx

	var currentTxnStartTS uint64
	oprStartTime := time.Now()
	ctx = kv.WithInternalSourceAndTaskType(ctx, w.jobContext.ddlJobSourceType(), kvutil.ExplicitTypeDDL)
	bfCtx := w.GetCtx()
	originBatchCnt := bfCtx.batchCnt
	defer func() {
		bfCtx.batchCnt = originBatchCnt
	}()

	attempts := 0
	var nextWindow scanWindow
	for {
		attempts++

		err := kv.RunInNewTxn(ctx, w.ddlCtx.store, false, func(_ context.Context, txn kv.Transaction) error {
			currentTxnStartTS = txn.StartTS()
			taskCtx.addedCount = 0
			taskCtx.scanCount = 0
			updateTxnEntrySizeLimitIfNeeded(txn)
			txn.SetOption(kv.Priority, taskRange.priority)
			if tagger := w.GetCtx().getResourceGroupTaggerForTopSQL(taskRange.getJobID()); tagger != nil {
				txn.SetOption(kv.ResourceGroupTagger, tagger)
			}
			txn.SetOption(kv.ResourceGroupName, w.jobContext.resourceGroupName)
			rs, err := fetchTempIndexVals(
				w.jobContext, w.store, w.table, w.currentIndex, txn,
				taskRange.startKey, taskRange.endKey,
				bfCtx.batchCnt, w.buffers)
			if err != nil {
				return errors.Trace(err)
			}
			taskCtx.nextKey = rs.nextKey
			taskCtx.done = rs.done
			nextWindow = rs.nextWindow

			err = batchCheckTemporaryUniqueKey(txn, w.table, w.currentIndex, w.buffers.originIdxKeys, w.buffers.tmpIdxRecords)
			if err != nil {
				return errors.Trace(err)
			}

			for i, idxRecord := range w.buffers.tmpIdxRecords {
				// Retire processed temp history even when the normal index needs no update.
				// A surviving delete marker could hide a later normal entry for the same handle.
				err = txn.GetMemBuffer().Delete(w.buffers.tmpIdxKeys[i])
				if err != nil {
					return err
				}

				if idxRecord.skip {
					continue
				}

				originIdxKey := w.buffers.originIdxKeys[i]
				if idxRecord.delete {
					err = txn.GetMemBuffer().Delete(originIdxKey)
				} else {
					err = txn.GetMemBuffer().Set(originIdxKey, idxRecord.vals)
				}
				if err != nil {
					return err
				}

				failpoint.InjectCall("mockDMLExecutionMergingInTxn")

				taskCtx.addedCount++
			}
			return nil
		})
		if err != nil {
			if kv.IsTxnRetryableError(err) {
				if err := w.ddlCtx.isReorgRunnable(ctx, false); err != nil {
					return taskCtx, errors.Trace(err)
				}
				if bfCtx.batchCnt > 1 {
					bfCtx.batchCnt /= 2
				}
				w.conflictCounter.Add(1)
				backoff := kv.BackOff(uint(attempts))
				logutil.DDLLogger().Warn("temp index merge worker retry",
					zap.Int64("jobID", taskRange.jobID),
					zap.Int("batchCnt", bfCtx.batchCnt),
					zap.Int("attempts", attempts),
					zap.Duration("backoff", time.Duration(backoff)),
					zap.Uint64("startTS", currentTxnStartTS),
					zap.Error(err))
				continue
			}
			return taskCtx, errors.Trace(err)
		}
		w.buffers.scanWindow = nextWindow
		break
	}

	metrics.DDLSetTempIndexScanAndMerge(w.table.Meta().ID, uint64(taskCtx.scanCount), uint64(taskCtx.addedCount))
	failpoint.Inject("mockDMLExecutionMerging", func(val failpoint.Value) {
		//nolint:forcetypeassert
		if val.(bool) && MockDMLExecutionMerging != nil {
			MockDMLExecutionMerging()
		}
	})
	logSlowOperations(time.Since(oprStartTime), "AddIndexMergeDataInTxn", 3000)
	return
}

func findIndexInfoByDecodingKey(indexes []table.Index, key kv.Key) (*model.IndexInfo, error) {
	indexID, err := tablecodec.DecodeIndexID(key)
	if err != nil {
		return nil, errors.Trace(err)
	}
	indexID &= tablecodec.IndexIDMask
	for _, idx := range indexes {
		idxInfo := idx.Meta()
		if idxInfo.ID == indexID {
			return idxInfo, nil
		}
	}
	return nil, errors.Errorf("index (id=%d) not found", indexID)
}

func (w *mergeIndexWorker) AddMetricInfo(cnt float64) {
	w.metricCounter.Add(cnt)
}

func (*mergeIndexWorker) String() string {
	return typeAddIndexMergeTmpWorker.String()
}

func (w *mergeIndexWorker) GetCtx() *backfillCtx {
	return w.backfillCtx
}

type tempIdxBuffers struct {
	targetBatchCnt int
	scanWindow     scanWindow

	tmpIdxRecords []*temporaryIndexRecord
	originIdxKeys []kv.Key
	tmpIdxKeys    []kv.Key
}

func newTempIdxBuffers(size int) *tempIdxBuffers {
	return &tempIdxBuffers{
		targetBatchCnt: size,
		tmpIdxRecords:  make([]*temporaryIndexRecord, 0, size),
		originIdxKeys:  make([]kv.Key, 0, size),
		tmpIdxKeys:     make([]kv.Key, 0, size),
	}
}

func (b *tempIdxBuffers) reset() {
	b.tmpIdxRecords = b.tmpIdxRecords[:0]
	b.originIdxKeys = b.originIdxKeys[:0]
	b.tmpIdxKeys = b.tmpIdxKeys[:0]
}

func (b *tempIdxBuffers) add(idxRecord *temporaryIndexRecord, originIdxKey, tmpIdxKey kv.Key) {
	b.tmpIdxRecords = append(b.tmpIdxRecords, idxRecord)
	b.originIdxKeys = append(b.originIdxKeys, originIdxKey)
	b.tmpIdxKeys = append(b.tmpIdxKeys, tmpIdxKey)
}

func (b *tempIdxBuffers) len() int {
	return len(b.tmpIdxRecords)
}

type tempIdxResult struct {
	nextWindow scanWindow
	scanCount  int
	addCount   int
	// writtenBytes is the size of the transaction that merged this range. It is
	// reported up so the merge DXF task can account RU the same way the
	// transactional backfill workers do.
	writtenBytes int
	nextKey      kv.Key
	done         bool
}

func fetchTempIndexVals(
	reorgCtx *ReorgContext,
	store kv.Storage,
	tbl table.Table,
	idx *model.IndexInfo,
	txn kv.Transaction,
	start, end kv.Key,
	batchCnt int,
	buffers *tempIdxBuffers,
) (tempIdxResult, error) {
	startTime := time.Now()
	buffers.reset()
	oprStartTime := startTime
	idxPrefix := tbl.IndexPrefix()
	var lastKey kv.Key
	scanCnt := 0
	err := buffers.scanWindow.iterate(reorgCtx, store, idxPrefix, txn.StartTS(),
		start, end, batchCnt, buffers.len,
		func(_ kv.Handle, indexKey kv.Key, rawValue []byte) (more bool, err error) {
			oprEndTime := time.Now()
			logSlowOperations(oprEndTime.Sub(oprStartTime), "iterate temporary index in merge process", 0)
			oprStartTime = oprEndTime

			if indexKey.Cmp(end) >= 0 {
				return false, nil
			}

			tempIdxVal, err := tablecodec.DecodeTempIndexValue(rawValue)
			if err != nil {
				return false, err
			}
			tempIdxVal, err = decodeTempIndexHandleFromIndexKV(indexKey, tempIdxVal, len(idx.Columns))
			if err != nil {
				return false, err
			}

			scanCnt += len(tempIdxVal)
			tempIdxVal = tempIdxVal.FilterOverwritten()

			// Extract the operations on the original index and replay them later.
			for _, elem := range tempIdxVal {
				if elem.KeyVer == tablecodec.TempIndexKeyTypeMerge || elem.KeyVer == tablecodec.TempIndexKeyTypeDelete {
					// For 'm' version kvs, they are double-written.
					// For 'd' version kvs, they are written before reorg (delete-only or write-only) and can be dropped safely.
					continue
				}

				originIdxKey := make([]byte, len(indexKey))
				copy(originIdxKey, indexKey)
				tablecodec.TempIndexKey2IndexKey(originIdxKey)

				idxRecord := &temporaryIndexRecord{
					handle: elem.Handle,
					delete: elem.Delete,
					unique: elem.Distinct,
					skip:   false,
				}
				if !elem.Delete {
					idxRecord.vals = elem.Value
					idxRecord.distinct = tablecodec.IndexKVIsUnique(elem.Value)
				}
				buffers.add(idxRecord, originIdxKey, indexKey)
			}

			lastKey = indexKey
			// Stop on the last processed key so a full batch does not fetch another scan page.
			return buffers.len() < batchCnt, nil
		})

	nextWindow := buffers.scanWindow
	if err == nil && buffers.len() > 0 && lastKey != nil {
		endObs := lastKey
		if start.Cmp(endObs) >= 0 {
			endObs = lastKey.Next()
		}
		targetBatchCnt := max(buffers.targetBatchCnt, batchCnt)
		if w := estimateScanWindow(start, endObs, buffers.len(), targetBatchCnt); w.valid() {
			nextWindow = w
		}
	}

	taskDone := buffers.len() == 0
	var nextKey kv.Key
	if taskDone {
		nextKey = end
	} else {
		nextKey = lastKey
	}

	if logutil.DDLLogger().Level() == zapcore.DebugLevel {
		logutil.DDLLogger().Debug("merge temp index txn fetches handle info",
			zap.Uint64("txnStartTS", txn.StartTS()),
			zap.String("start", hex.EncodeToString(start)),
			zap.String("end", hex.EncodeToString(end)),
			zap.Duration("takeTime", time.Since(startTime)))
	}
	return tempIdxResult{
		nextWindow: nextWindow,
		scanCount:  scanCnt,
		nextKey:    nextKey.Next(),
		done:       taskDone,
	}, errors.Trace(err)
}

func decodeTempIndexHandleFromIndexKV(indexKey kv.Key, tmpVal tablecodec.TempIndexValue, idxColLen int) (ret tablecodec.TempIndexValue, err error) {
	for _, elem := range tmpVal {
		if elem.Handle == nil {
			// If the handle is not found in the value of the temp index, it means
			// 1) This is not a deletion marker, the handle is in the key or the origin value.
			// 2) This is a deletion marker, but the handle is in the key of temp index.
			elem.Handle, err = tablecodec.DecodeIndexHandle(indexKey, elem.Value, idxColLen)
			if err != nil {
				return nil, err
			}
		}
	}
	return tmpVal, nil
}
