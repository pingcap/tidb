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

package ingestctrl

import (
	"context"
	"encoding/json"
	"fmt"
	"math"

	"github.com/cockroachdb/pebble"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/br/pkg/logutil"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/lightning/pkg/errormanager"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/util"
	tidblogutil "github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/tikv/client-go/v2/tikv"
	"go.uber.org/zap"
)

// DupeController is used to collect duplicate keys from local and remote data source and resolve duplication.
// It borrows its clients, duplicate database, and error manager from the caller.
type DupeController struct {
	splitCli  split.SplitClient
	tikvCli   *tikv.KVStore
	tikvCodec tikv.Codec
	errorMgr  *errormanager.ErrorManager
	// number of workers to do duplicate detection on local db and TiKV
	// on TiKV, it is the max number of regions being checked concurrently
	dupeConcurrency     int
	duplicateDB         *pebble.DB
	keyAdapter          common.KeyAdapter
	importClientFactory importClientFactory
	resourceGroupName   string
	taskType            string
}

// CollectLocalDuplicateRows collect duplicate keys from local db. We will store the duplicate keys which
// may be repeated with other keys in local data source.
func (local *DupeController) CollectLocalDuplicateRows(ctx context.Context, tbl table.Table, tableName string, opts *encode.SessionOptions, algorithm config.DuplicateResolutionAlgorithm) (hasDupe bool, err error) {
	logger := log.Wrap(tidblogutil.Logger(ctx)).With(zap.String("table", tableName)).Begin(zap.InfoLevel, "[detect-dupe] collect local duplicate keys")
	defer func() {
		logger.End(zap.ErrorLevel, err)
	}()

	duplicateManager, err := NewDupeDetector(tbl, tableName, local.splitCli, local.tikvCli, local.tikvCodec,
		local.errorMgr, opts, local.dupeConcurrency, log.Wrap(tidblogutil.Logger(ctx)), local.resourceGroupName, local.taskType)
	if err != nil {
		return false, errors.Trace(err)
	}
	if err := duplicateManager.CollectDuplicateRowsFromDupDB(ctx, local.duplicateDB, local.keyAdapter, algorithm); err != nil {
		return false, errors.Trace(err)
	}
	return duplicateManager.HasDuplicate(), nil
}

// CollectRemoteDuplicateRows collect duplicate keys from remote TiKV storage. This keys may be duplicate with
// the data import by other lightning.
// TODO: revise the returned arguments to (hasDupe bool, dupInfo *DupInfo, err error) to distinguish the conflict error and the common error
func (local *DupeController) CollectRemoteDuplicateRows(
	ctx context.Context,
	tbl table.Table,
	tableName string,
	opts *encode.SessionOptions,
	algorithm config.DuplicateResolutionAlgorithm,
) (hasDupe bool, err error) {
	logger := log.Wrap(tidblogutil.Logger(ctx)).With(zap.String("table", tableName)).Begin(zap.InfoLevel, "[detect-dupe] collect remote duplicate keys")
	defer func() {
		logger.End(zap.ErrorLevel, err)
	}()

	duplicateManager, err := NewDupeDetector(tbl, tableName, local.splitCli, local.tikvCli, local.tikvCodec,
		local.errorMgr, opts, local.dupeConcurrency, log.Wrap(tidblogutil.Logger(ctx)), local.resourceGroupName, local.taskType)
	if err != nil {
		return false, errors.Trace(err)
	}
	err = duplicateManager.collectDuplicateRowsFromTiKV(ctx, local.importClientFactory, algorithm)
	if err != nil {
		return common.ErrFoundDataConflictRecords.Equal(err) || common.ErrFoundIndexConflictRecords.Equal(err), errors.Trace(err)
	}
	return duplicateManager.HasDuplicate(), nil
}

// ResolveDuplicateRows resolves duplicated rows by deleting/inserting data
// according to the required algorithm.
func (local *DupeController) ResolveDuplicateRows(ctx context.Context, tbl table.Table, tableName string, algorithm config.DuplicateResolutionAlgorithm) (err error) {
	logger := log.Wrap(tidblogutil.Logger(ctx)).With(zap.String("table", tableName)).Begin(zap.InfoLevel, "[resolve-dupe] resolve duplicate rows")
	defer func() {
		logger.End(zap.ErrorLevel, err)
	}()

	switch algorithm {
	case config.NoneOnDup:
		logger.Warn("skipping resolution due to selected algorithm. this table will become inconsistent!", zap.String("category", "resolve-dupe"), zap.Stringer("algorithm", algorithm))
		return nil
	case config.ReplaceOnDup:
	default:
		panic(fmt.Sprintf("[resolve-dupe] unknown conflict.strategy algorithm %v", algorithm))
	}

	pool := util.NewWorkerPool(uint(local.dupeConcurrency), "resolve duplicate rows")

	tblInfo, err := json.Marshal(tbl.Meta())
	if err != nil {
		return errors.Trace(err)
	}
	logger.Debug("got tblInfo from tbl",
		zap.ByteString("tblInfo", tblInfo))

	err = local.errorMgr.ReplaceConflictKeys(
		ctx, tbl, tableName, pool,
		func(ctx context.Context, key []byte) ([]byte, error) {
			value, err := local.getLatestValue(ctx, logger, key)
			if err != nil {
				return nil, errors.Trace(err)
			}
			return value, nil
		},
		func(ctx context.Context, keys [][]byte) error {
			err := local.deleteDuplicateRows(ctx, logger, keys)
			if err != nil {
				logger.Warn("delete duplicate rows encounter error", log.ShortError(err))
				return common.ErrResolveDuplicateRows.Wrap(errors.Trace(err)).GenWithStackByArgs(tableName)
			}
			return nil
		},
	)

	return errors.Trace(err)
}

func (local *DupeController) getLatestValue(
	ctx context.Context,
	logger *log.Task,
	key []byte,
) ([]byte, error) {
	snapshot := local.tikvCli.GetSnapshot(math.MaxUint64)
	entry, err := snapshot.Get(ctx, key)
	value := entry.Value
	logger.Debug("getLatestValue",
		logutil.Key("key", key),
		zap.Binary("value", value),
		zap.Error(err))
	if err != nil {
		return nil, errors.Trace(err)
	}
	return value, nil
}

func (local *DupeController) deleteDuplicateRows(
	ctx context.Context,
	logger *log.Task,
	keys [][]byte,
) (err error) {
	// Starts a Delete transaction.
	txn, err := local.tikvCli.Begin()
	if err != nil {
		return errors.Trace(err)
	}
	defer func() {
		if err == nil {
			err = txn.Commit(ctx)
		} else {
			if rollbackErr := txn.Rollback(); rollbackErr != nil {
				logger.Warn("failed to rollback transaction", zap.Error(rollbackErr))
			}
		}
	}()

	for _, key := range keys {
		logger.Debug("deleteDuplicateRows will delete key",
			zap.String("category", "resolve-dupe"),
			logutil.Key("key", key))
		if err := txn.Delete(key); err != nil {
			return errors.Trace(err)
		}
	}

	logger.Debug("number of KV pairs deleted", zap.String("category", "resolve-dupe"), zap.Int("count", txn.Len()))
	return nil
}
