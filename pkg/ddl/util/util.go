// Copyright 2017 PingCAP, Inc.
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

package util

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/etcd"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/tikv/client-go/v2/tikvrpc"
	clientv3 "go.etcd.io/etcd/client/v3"
	atomicutil "go.uber.org/atomic"
	"go.uber.org/zap"
)

const (
	deleteRangesTable            = `gc_delete_range`
	doneDeleteRangesTable        = `gc_delete_range_done`
	loadDeleteRangeSQL           = `SELECT HIGH_PRIORITY job_id, element_id, start_key, end_key FROM mysql.%n WHERE ts < %?`
	loadDeleteRangesAfterJobSQL  = `SELECT HIGH_PRIORITY job_id, start_key, end_key FROM mysql.%n WHERE job_id > %?`
	recordDoneDeletedRangeSQL    = `INSERT IGNORE INTO mysql.gc_delete_range_done SELECT * FROM mysql.gc_delete_range WHERE job_id = %? AND element_id = %?`
	completeDeleteRangeSQL       = `DELETE FROM mysql.gc_delete_range WHERE job_id = %? AND element_id = %?`
	completeDeleteMultiRangesSQL = `DELETE FROM mysql.gc_delete_range WHERE job_id = %?`
	updateDeleteRangeSQL         = `UPDATE mysql.gc_delete_range SET start_key = %? WHERE job_id = %? AND element_id = %? AND start_key = %?`
	deleteDoneRecordSQL          = `DELETE FROM mysql.gc_delete_range_done WHERE job_id = %? AND element_id = %?`
	loadGlobalVarsSQL            = `SELECT HIGH_PRIORITY variable_name, variable_value from mysql.global_variables where variable_name in (` // + nameList + ")"
	// DDLOwnerKey is the ddl owner path that is saved to etcd.
	DDLOwnerKey = "/tidb/ddl/fg/owner"
	// DDLAllSchemaVersions is the path on etcd that is used to store all servers current schema versions.
	DDLAllSchemaVersions = "/tidb/ddl/all_schema_versions"
	// DDLAllSchemaVersionsByJob is the path on etcd that is used to store all servers current schema versions.
	// /tidb/ddl/all_schema_by_job_versions/<job-id>/<tidb-id> ---> <schema-version>
	DDLAllSchemaVersionsByJob = "/tidb/ddl/all_schema_by_job_versions"
	// DDLGlobalSchemaVersion is the path on etcd that is used to store the latest schema versions.
	DDLGlobalSchemaVersion = "/tidb/ddl/global_schema_version"
	// AddingDDLJobNotifyKey is the key in etcd to notify DDL scheduler that
	// there is a new DDL job.
	AddingDDLJobNotifyKey = "/tidb/ddl/add_ddl_job_general"
	// ServerGlobalState is the path on etcd that is used to store the server global state.
	ServerGlobalState = "/tidb/server/global_state"
	// SysVarCacheKey is the path on etcd that is used to notify servers to
	// reload their sysvar caches.
	SysVarCacheKey = "/tidb/sysvars"
	// SessionTTL is the etcd session's TTL in seconds.
	SessionTTL = 90
)

// HasSysDB returns whether a job involves a system-related database.
func HasSysDB(job *model.Job) bool {
	for _, info := range job.GetInvolvingSchemaInfo() {
		if metadef.IsSystemRelatedDB(info.Database) {
			return true
		}
	}
	return false
}

// PauseRunningJob changes a runnable job to the pausing state.
func PauseRunningJob(job *model.Job, byWho model.AdminCommandOperator) error {
	if job.IsPausing() || job.IsPaused() {
		return dbterror.ErrPausedDDLJob.GenWithStackByArgs(job.ID)
	}
	if !job.IsPausable() {
		errMsg := fmt.Sprintf("state [%s] or schema state [%s]", job.State.String(), job.SchemaState.String())
		return dbterror.ErrCannotPauseDDLJob.GenWithStackByArgs(job.ID, errMsg)
	}

	job.State = model.JobStatePausing
	job.AdminOperator = byWho
	return nil
}

// DelRangeTask is for run delete-range command in gc_worker.
type DelRangeTask struct {
	StartKey  kv.Key
	EndKey    kv.Key
	JobID     int64
	ElementID int64
}

// Range returns the range [start, end) to delete.
func (t DelRangeTask) Range() (start kv.Key, end kv.Key) {
	return t.StartKey, t.EndKey
}

// LoadDeleteRanges loads delete range tasks from gc_delete_range table.
func LoadDeleteRanges(ctx context.Context, sctx sessionctx.Context, safePoint uint64) (ranges []DelRangeTask, _ error) {
	return loadDeleteRangesFromTable(ctx, sctx, deleteRangesTable, safePoint)
}

// LoadDoneDeleteRanges loads deleted ranges from gc_delete_range_done table.
func LoadDoneDeleteRanges(ctx context.Context, sctx sessionctx.Context, safePoint uint64) (ranges []DelRangeTask, _ error) {
	return loadDeleteRangesFromTable(ctx, sctx, doneDeleteRangesTable, safePoint)
}

func loadDeleteRangesFromTable(ctx context.Context, sctx sessionctx.Context, table string, safePoint uint64) (ranges []DelRangeTask, _ error) {
	rs, err := sctx.GetSQLExecutor().ExecuteInternal(ctx, loadDeleteRangeSQL, table, safePoint)
	if rs != nil {
		defer terror.Call(rs.Close)
	}
	if err != nil {
		return nil, errors.Trace(err)
	}

	req := rs.NewChunk(nil)
	it := chunk.NewIterator4Chunk(req)
	for {
		err = rs.Next(context.TODO(), req)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if req.NumRows() == 0 {
			break
		}

		for row := it.Begin(); row != it.End(); row = it.Next() {
			startKey, err := hex.DecodeString(row.GetString(2))
			if err != nil {
				return nil, errors.Trace(err)
			}
			endKey, err := hex.DecodeString(row.GetString(3))
			if err != nil {
				return nil, errors.Trace(err)
			}
			ranges = append(ranges, DelRangeTask{
				JobID:     row.GetInt64(0),
				ElementID: row.GetInt64(1),
				StartKey:  startKey,
				EndKey:    endKey,
			})
		}
	}
	return ranges, nil
}

// CompleteDeleteRange moves a record from gc_delete_range table to gc_delete_range_done table.
func CompleteDeleteRange(sctx sessionctx.Context, dr DelRangeTask, needToRecordDone bool) error {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)

	_, err := sctx.GetSQLExecutor().ExecuteInternal(ctx, "BEGIN")
	if err != nil {
		return errors.Trace(err)
	}

	if needToRecordDone {
		_, err = sctx.GetSQLExecutor().ExecuteInternal(ctx, recordDoneDeletedRangeSQL, dr.JobID, dr.ElementID)
		if err != nil {
			return errors.Trace(err)
		}
	}

	err = RemoveFromGCDeleteRange(sctx, dr.JobID, dr.ElementID)
	if err != nil {
		return errors.Trace(err)
	}
	_, err = sctx.GetSQLExecutor().ExecuteInternal(ctx, "COMMIT")
	return errors.Trace(err)
}

// RemoveFromGCDeleteRange is exported for ddl pkg to use.
func RemoveFromGCDeleteRange(sctx sessionctx.Context, jobID, elementID int64) error {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	_, err := sctx.GetSQLExecutor().ExecuteInternal(ctx, completeDeleteRangeSQL, jobID, elementID)
	return errors.Trace(err)
}

// RemoveMultiFromGCDeleteRange is exported for ddl pkg to use.
func RemoveMultiFromGCDeleteRange(ctx context.Context, sctx sessionctx.Context, jobID int64) error {
	_, err := sctx.GetSQLExecutor().ExecuteInternal(ctx, completeDeleteMultiRangesSQL, jobID)
	return errors.Trace(err)
}

type deleteRangeRow struct {
	startKey kv.Key
	endKey   kv.Key
	jobID    int64
}

func queryDeleteRangeRowsAfterJob(ctx context.Context, sctx sessionctx.Context, table string, dropJobID int64) ([]deleteRangeRow, error) {
	rs, err := sctx.GetSQLExecutor().ExecuteInternal(ctx, loadDeleteRangesAfterJobSQL, table, dropJobID)
	if rs != nil {
		defer terror.Call(rs.Close)
	}
	if err != nil {
		return nil, errors.Trace(err)
	}

	var rows []deleteRangeRow
	req := rs.NewChunk(nil)
	it := chunk.NewIterator4Chunk(req)
	for {
		if err = rs.Next(ctx, req); err != nil {
			return nil, errors.Trace(err)
		}
		if req.NumRows() == 0 {
			break
		}
		for row := it.Begin(); row != it.End(); row = it.Next() {
			startKey, err := hex.DecodeString(row.GetString(1))
			if err != nil {
				return nil, errors.Trace(err)
			}
			endKey, err := hex.DecodeString(row.GetString(2))
			if err != nil {
				return nil, errors.Trace(err)
			}
			rows = append(rows, deleteRangeRow{
				jobID:    row.GetInt64(0),
				startKey: startKey,
				endKey:   endKey,
			})
		}
	}
	return rows, nil
}

// isWholeTableRangeCoveringPhysicalID reports whether [startKey, endKey) is a non-index-only
// GC delete range that overlaps any physical table/partition ID in idSet/sortedIDs.
func isWholeTableRangeCoveringPhysicalID(startKey, endKey kv.Key, idSet map[int64]struct{}, sortedIDs []int64) (int64, bool) {
	if bytes.Compare(startKey, endKey) >= 0 {
		return 0, false
	}
	startID := tablecodec.DecodeTableID(startKey)
	endID := tablecodec.DecodeTableID(endKey)
	// Skip pure index ranges; partially-advanced emulator ranges still end at EncodeTablePrefix(id+1).
	if startID > 0 && startID == endID && tablecodec.IsIndexKey(startKey) && tablecodec.IsIndexKey(endKey) {
		return 0, false
	}
	if startID > 0 && endID == startID+1 {
		if _, ok := idSet[startID]; ok {
			return startID, true
		}
		return 0, false
	}
	lo, hi := 0, len(sortedIDs)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if bytes.Compare(tablecodec.EncodeTablePrefix(sortedIDs[mid]+1), startKey) > 0 {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	if lo < len(sortedIDs) && bytes.Compare(tablecodec.EncodeTablePrefix(sortedIDs[lo]), endKey) < 0 {
		return sortedIDs[lo], true
	}
	return 0, false
}

// RemoveRecoverFromGCDeleteRange verifies that no newer job (> dropJobID) has a pending or
// completed whole-table/partition delete range covering physicalTableIDs, then deletes dropJobID's rows.
func RemoveRecoverFromGCDeleteRange(ctx context.Context, sctx sessionctx.Context, dropJobID int64, physicalTableIDs []int64) error {
	if dropJobID == 0 {
		return nil
	}
	if ctx.Value(kv.RequestSourceKey) == nil {
		ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnDDL)
	}

	idSet := make(map[int64]struct{}, len(physicalTableIDs))
	sortedIDs := make([]int64, 0, len(physicalTableIDs))
	for _, id := range physicalTableIDs {
		if id <= 0 {
			continue
		}
		if _, exists := idSet[id]; exists {
			continue
		}
		idSet[id] = struct{}{}
		sortedIDs = append(sortedIDs, id)
	}
	slices.Sort(sortedIDs)

	if len(sortedIDs) > 0 {
		// Check strictly > dropJobID so unistore emulator GC completing dropJobID itself does not reject recovery.
		for _, tc := range []struct {
			table string
			state string
		}{
			{table: doneDeleteRangesTable, state: "completed"},
			{table: deleteRangesTable, state: "pending"},
		} {
			rows, err := queryDeleteRangeRowsAfterJob(ctx, sctx, tc.table, dropJobID)
			if err != nil {
				return errors.Trace(err)
			}
			for _, row := range rows {
				if matchedID, ok := isWholeTableRangeCoveringPhysicalID(row.startKey, row.endKey, idSet, sortedIDs); ok {
					return dbterror.ErrInvalidDDLJob.GenWithStack(
						"cannot recover from drop job %d: table/partition ID %d has newer %s GC delete range from job %d",
						dropJobID, matchedID, tc.state, row.jobID,
					)
				}
			}
		}
	}

	return RemoveMultiFromGCDeleteRange(ctx, sctx, dropJobID)
}

// DeleteDoneRecord removes a record from gc_delete_range_done table.
func DeleteDoneRecord(sctx sessionctx.Context, dr DelRangeTask) error {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	_, err := sctx.GetSQLExecutor().ExecuteInternal(ctx, deleteDoneRecordSQL, dr.JobID, dr.ElementID)
	return errors.Trace(err)
}

// UpdateDeleteRange is only for emulator.
func UpdateDeleteRange(sctx sessionctx.Context, dr DelRangeTask, newStartKey, oldStartKey kv.Key) error {
	newStartKeyHex := hex.EncodeToString(newStartKey)
	oldStartKeyHex := hex.EncodeToString(oldStartKey)
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	_, err := sctx.GetSQLExecutor().ExecuteInternal(ctx, updateDeleteRangeSQL, newStartKeyHex, dr.JobID, dr.ElementID, oldStartKeyHex)
	return errors.Trace(err)
}

// LoadGlobalVars loads global variable from mysql.global_variables.
func LoadGlobalVars(sctx sessionctx.Context, varNames ...string) error {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	e := sctx.GetRestrictedSQLExecutor()
	var buf strings.Builder
	buf.WriteString(loadGlobalVarsSQL)
	paramNames := make([]any, 0, len(varNames))
	for i, name := range varNames {
		if i > 0 {
			buf.WriteString(", ")
		}
		buf.WriteString("%?")
		paramNames = append(paramNames, name)
	}
	buf.WriteString(")")
	rows, _, err := e.ExecRestrictedSQL(ctx, nil, buf.String(), paramNames...)
	if err != nil {
		return errors.Trace(err)
	}
	for _, row := range rows {
		varName := row.GetString(0)
		varValue := row.GetString(1)
		//nolint:forbidigo
		if err = sctx.GetSessionVars().SetSystemVarWithoutValidation(varName, varValue); err != nil {
			return err
		}
	}
	return nil
}

// GetTimeZone gets the session location's zone name and offset.
func GetTimeZone(sctx sessionctx.Context) (string, int) {
	loc := sctx.GetSessionVars().Location()
	name := loc.String()
	if name != "" {
		_, err := time.LoadLocation(name)
		if err == nil {
			return name, 0
		}
	}
	_, offset := time.Now().In(loc).Zone()
	return "", offset
}

// enableEmulatorGC means whether to enable emulator GC. The default is enable.
// In some unit tests, we want to stop emulator GC, then wen can set enableEmulatorGC to 0.
var emulatorGCEnable = atomicutil.NewInt32(1)

// EmulatorGCEnable enables emulator gc. It exports for testing.
func EmulatorGCEnable() {
	emulatorGCEnable.Store(1)
}

// EmulatorGCDisable disables emulator gc. It exports for testing.
func EmulatorGCDisable() {
	emulatorGCEnable.Store(0)
}

// IsEmulatorGCEnable indicates whether emulator GC enabled. It exports for testing.
func IsEmulatorGCEnable() bool {
	return emulatorGCEnable.Load() == 1
}

var internalResourceGroupTag = []byte{0}

// GetInternalResourceGroupTaggerForTopSQL only use for testing.
func GetInternalResourceGroupTaggerForTopSQL() tikvrpc.ResourceGroupTagger {
	tagger := func(req *tikvrpc.Request) {
		req.ResourceGroupTag = internalResourceGroupTag
	}
	return tagger
}

// IsInternalResourceGroupTaggerForTopSQL use for testing.
func IsInternalResourceGroupTaggerForTopSQL(tag []byte) bool {
	return bytes.Equal(tag, internalResourceGroupTag)
}

// DeleteKeysWithPrefixFromEtcd deletes keys with prefix from etcd.
func DeleteKeysWithPrefixFromEtcd(prefix string, etcdCli *clientv3.Client, retryCnt int, timeout time.Duration) error {
	var err error
	ctx := context.Background()
	for i := range retryCnt {
		childCtx, cancel := context.WithTimeout(ctx, timeout)
		_, err = etcdCli.Delete(childCtx, prefix, clientv3.WithPrefix())
		cancel()
		if err == nil {
			return nil
		}
		metrics.RetryableErrorCount.WithLabelValues(err.Error()).Inc()
		logutil.DDLLogger().Warn(
			"etcd-cli delete prefix failed",
			zap.String("prefix", prefix),
			zap.Error(err),
			zap.Int("retryCnt", i),
		)
	}
	return errors.Trace(err)
}

// PutKVToEtcdMono puts key value to etcd monotonously.
// etcdCli is client of etcd.
// retryCnt is retry time when an error occurs.
// opts are configures of etcd Operations.
func PutKVToEtcdMono(ctx context.Context, etcdCli *clientv3.Client, retryCnt int, key, val string,
	opts ...clientv3.OpOption) error {
	var err error
	for i := range retryCnt {
		if err = ctx.Err(); err != nil {
			return errors.Trace(err)
		}

		childCtx, cancel := context.WithTimeout(ctx, etcd.KeyOpDefaultTimeout)
		var resp *clientv3.GetResponse
		resp, err = etcdCli.Get(childCtx, key)
		if err != nil {
			cancel()
			logutil.DDLLogger().Warn("etcd-cli put kv failed", zap.String("key", key), zap.String("value", val), zap.Error(err), zap.Int("retryCnt", i))
			time.Sleep(etcd.KeyOpRetryInterval)
			continue
		}
		prevRevision := int64(0)
		if len(resp.Kvs) > 0 {
			prevRevision = resp.Kvs[0].ModRevision
		}

		var txnResp *clientv3.TxnResponse
		txnResp, err = etcdCli.Txn(childCtx).
			If(clientv3.Compare(clientv3.ModRevision(key), "=", prevRevision)).
			Then(clientv3.OpPut(key, val, opts...)).
			Commit()

		cancel()

		if err == nil && txnResp.Succeeded {
			return nil
		}

		if err == nil {
			err = errors.New("performing compare-and-swap during PutKVToEtcd failed")
		}

		metrics.RetryableErrorCount.WithLabelValues(err.Error()).Inc()
		logutil.DDLLogger().Warn("etcd-cli put kv failed", zap.String("key", key), zap.String("value", val), zap.Error(err), zap.Int("retryCnt", i))
		time.Sleep(etcd.KeyOpRetryInterval)
	}
	return errors.Trace(err)
}

// PutKVToEtcd puts key value to etcd.
// etcdCli is client of etcd.
// retryCnt is retry time when an error occurs.
// opts are configures of etcd Operations.
func PutKVToEtcd(ctx context.Context, etcdCli *clientv3.Client, retryCnt int, key, val string,
	opts ...clientv3.OpOption) error {
	var err error
	for i := range retryCnt {
		if err = ctx.Err(); err != nil {
			return errors.Trace(err)
		}

		// Mock error for test
		failpoint.Inject("PutKVToEtcdError", func(val failpoint.Value) {
			if val.(bool) && strings.Contains(key, "all_schema_versions") {
				failpoint.Continue()
			}
		})

		childCtx, cancel := context.WithTimeout(ctx, etcd.KeyOpDefaultTimeout)
		_, err = etcdCli.Put(childCtx, key, val, opts...)
		cancel()
		if err == nil {
			return nil
		}
		metrics.RetryableErrorCount.WithLabelValues(err.Error()).Inc()
		logutil.DDLLogger().Warn("etcd-cli put kv failed", zap.String("key", key), zap.String("value", val), zap.Error(err), zap.Int("retryCnt", i))
		time.Sleep(etcd.KeyOpRetryInterval)
	}
	return errors.Trace(err)
}

// WrapKey2String wraps the key to a string.
func WrapKey2String(key []byte) string {
	if len(key) == 0 {
		return "''"
	}
	return fmt.Sprintf("0x%x", key)
}

const (
	getRaftKvVersionSQL = "select `value` from information_schema.cluster_config where type = 'tikv' and `key` = 'storage.engine'"
	raftKv2             = "raft-kv2"
)

// IsRaftKv2 checks whether the raft-kv2 is enabled
func IsRaftKv2(ctx context.Context, sctx sessionctx.Context) (bool, error) {
	// Mock store does not support `show config` now, so we  use failpoint here
	// to control whether we are in raft-kv2
	failpoint.Inject("IsRaftKv2", func(v failpoint.Value) (bool, error) {
		v2, _ := v.(bool)
		return v2, nil
	})

	rs, err := sctx.GetSQLExecutor().ExecuteInternal(ctx, getRaftKvVersionSQL)
	if err != nil {
		return false, err
	}
	if rs == nil {
		return false, nil
	}

	defer terror.Call(rs.Close)
	//nolint:forbidigo
	rows, err := sqlexec.DrainRecordSet(ctx, rs, sctx.GetSessionVars().MaxChunkSize)
	if err != nil {
		return false, errors.Trace(err)
	}
	if len(rows) == 0 {
		return false, nil
	}

	// All nodes should have the same type of engine
	raftVersion := rows[0].GetString(0)
	return raftVersion == raftKv2, nil
}

// FolderNotEmpty returns true only when the folder is not empty.
func FolderNotEmpty(path string) bool {
	entries, _ := os.ReadDir(path)
	return len(entries) > 0
}

// GenKeyExistsErr builds a ErrKeyExists error.
func GenKeyExistsErr(key, value []byte, idxInfo *model.IndexInfo, tblInfo *model.TableInfo) error {
	if len(key) > 4 && key[0] == 'x' {
		// Start with 'x' means it contains the keyspace prefix. For details, see
		// https://github.com/tikv/client-go/blob/1a0daf3ee77f560debe0a386e760f2ae7164b6a5/internal/apicodec/codec_v2.go#L27
		if len(keyspace.GetKeyspaceNameBySettings()) > 0 {
			key = key[4:] // remove the keyspace prefix.
		}
	}
	indexName := fmt.Sprintf("%s.%s", tblInfo.Name.String(), idxInfo.Name.String())
	valueStr, err := tables.GenIndexValueFromIndex(key, value, tblInfo, idxInfo)
	if err != nil {
		logutil.DDLLogger().Warn("decode index key value / column value failed", zap.String("index", indexName),
			zap.String("key", hex.EncodeToString(key)), zap.String("value", hex.EncodeToString(value)), zap.Error(err))
		return errors.Trace(kv.ErrKeyExists.FastGenByArgs(key, indexName))
	}
	return kv.GenKeyExistsErr(valueStr, indexName)
}
