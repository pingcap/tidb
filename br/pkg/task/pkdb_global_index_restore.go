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

package task

import (
	"context"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/br/pkg/restore/ingestrec"
	restoreutils "github.com/pingcap/tidb/br/pkg/restore/utils"
	"github.com/pingcap/tidb/br/pkg/stream"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
)

func partitionIDsChanged(ids map[int64]int64) bool {
	for sourceID, targetID := range ids {
		if sourceID != targetID {
			return true
		}
	}
	return false
}

func recordSnapshotGlobalIndexes(tables []*restoreutils.CreatedTable) *ingestrec.IngestRecorder {
	recorder := ingestrec.New()
	for _, table := range tables {
		if table.Table.GetPartitionInfo() != nil && partitionIDsChanged(restoreutils.GetPartitionIDMap(table.Table, table.OldTable.Info)) {
			recorder.AddGlobalIndexes(table.Table)
		}
	}
	return recorder
}

func recordLogRestoreGlobalIndexes(recorder *ingestrec.IngestRecorder, schema infoschema.InfoSchema, dbs map[int64]*stream.DBReplace) {
	for _, db := range dbs {
		if db.FilteredOut {
			continue
		}
		for _, table := range db.TableMap {
			if table.FilteredOut || !partitionIDsChanged(table.PartitionMap) {
				continue
			}
			if info, ok := schema.TableInfoByID(table.TableID); ok {
				recorder.AddGlobalIndexes(info)
			}
		}
	}
}

func currentStorageSchemaVersion(ctx context.Context, store kv.Storage) (int64, error) {
	var version int64
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnBR)
	err := kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
		var err error
		version, err = meta.NewReader(txn).GetSchemaVersionWithNonEmptyDiff()
		return err
	})
	return version, errors.Trace(err)
}
