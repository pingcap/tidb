// Copyright 2021 PingCAP, Inc.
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

package executor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/kvproto/pkg/encryptionpb"
	"github.com/pingcap/tidb/br/pkg/glue"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/util/coretestsdk"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/stretchr/testify/require"
)

// NewBRIEGlueForTest exposes the SQL BACKUP/RESTORE glue to external package tests.
func NewBRIEGlueForTest(sctx sessionctx.Context) glue.Glue {
	return &tidbGlue{se: sctx}
}

func TestGlueGetVersion(t *testing.T) {
	g := tidbGlue{}
	version := g.GetVersion()
	require.Contains(t, version, `Release Version`)
	require.Contains(t, version, `Git Commit Hash`)
	require.Contains(t, version, `GoVersion`)
}

func TestBRIEKillMonitorHandlesWrappedQueryInterrupted(t *testing.T) {
	sctx := mock.NewContext()
	taskCtx, cancelTaskCtx := context.WithCancel(context.Background())
	t.Cleanup(cancelTaskCtx)
	tickCh := make(chan time.Time, 1)
	cancelled := make(chan struct{})

	go cancelBRIEOnKill(taskCtx, sctx, tickCh, func() {
		close(cancelled)
	})
	sctx.GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
	tickCh <- time.Now()

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("BRIE task was not cancelled after receiving QueryInterrupted")
	}
}

func TestMapBRIEErrPreservesCancelCause(t *testing.T) {
	sctx := mock.NewContext()

	err := mapBRIEErr(sctx, errors.New("disk full"), exeerrors.ErrBRIEBackupFailed)
	require.True(t, exeerrors.ErrBRIEBackupFailed.Equal(err), err)

	sctx.GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
	err = mapBRIEErr(sctx, context.Canceled, exeerrors.ErrBRIEBackupFailed)
	require.True(t, exeerrors.ErrQueryInterrupted.Equal(err), err)
	require.False(t, exeerrors.ErrBRIEBackupFailed.Equal(err))

	sctxNoKill := mock.NewContext()
	// CANCEL BR JOB cancels taskCtx without SQLKiller; keep 8124/8125.
	err = mapBRIEErr(sctxNoKill, context.Canceled, exeerrors.ErrBRIEBackupFailed)
	require.True(t, exeerrors.ErrBRIEBackupFailed.Equal(err), err)
	require.False(t, exeerrors.ErrQueryInterrupted.Equal(err))

	err = mapBRIEErr(sctxNoKill, context.Canceled, nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestClearTaskKeepsUnfinishedBRIETasks(t *testing.T) {
	ResetGlobalBRIEQueueForTest()
	t.Cleanup(ResetGlobalBRIEQueueForTest)
	sctx := mock.NewContext()
	ctx := context.Background()

	running := &brieTaskInfo{
		kind:    ast.BRIEKindBackup,
		storage: "noop://running",
	}
	_, runningID := globalBRIEQueue.registerTask(ctx, running)
	require.True(t, running.finishTime.IsZero())

	globalBRIEQueue.lastClearTime = time.Now().Add(-clearInterval - time.Second)
	globalBRIEQueue.clearTask(sctx.GetSessionVars().StmtCtx)

	_, ok := globalBRIEQueue.queryTask(runningID)
	require.True(t, ok, "still-running BRIE tasks must survive queue cleanup")
	require.True(t, globalBRIEQueue.cancelTask(runningID))

	finished := &brieTaskInfo{
		kind:       ast.BRIEKindBackup,
		storage:    "noop://finished",
		finishTime: types.NewTime(types.FromGoTime(time.Now().Add(-outdatedDuration.Duration-time.Minute)), mysql.TypeDatetime, 0),
	}
	_, finishedID := globalBRIEQueue.registerTask(ctx, finished)
	globalBRIEQueue.lastClearTime = time.Now().Add(-clearInterval - time.Second)
	globalBRIEQueue.clearTask(sctx.GetSessionVars().StmtCtx)
	_, ok = globalBRIEQueue.queryTask(finishedID)
	require.False(t, ok, "outdated finished BRIE tasks should still be garbage-collected")
}

func TestBRIEAcquireTaskCancellationRecordsTerminalState(t *testing.T) {
	ResetGlobalBRIEQueueForTest()
	t.Cleanup(ResetGlobalBRIEQueueForTest)
	bq := globalBRIEQueue
	bq.workerCh <- struct{}{}
	t.Cleanup(func() {
		select {
		case <-bq.workerCh:
		default:
		}
	})

	sctx := mock.NewContext()
	e := &BRIEExec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0),
		info: &brieTaskInfo{
			kind:    ast.BRIEKindBackup,
			storage: "noop://queued",
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	errCh := make(chan error, 1)
	go func() {
		errCh <- e.Next(ctx, exec.NewFirstChunk(e))
	}()

	require.Eventually(t, func() bool {
		_, ok := bq.queryTask(1)
		return ok
	}, time.Second, 10*time.Millisecond)
	cancel()
	var err error
	select {
	case err = <-errCh:
	case <-time.After(time.Second):
		t.Fatal("queued BRIE task did not return after cancellation")
	}
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, e.info.finishTime.IsZero())
	require.Equal(t, err.Error(), e.info.message)

	e.info.finishTime = types.NewTime(types.FromGoTime(time.Now().Add(-outdatedDuration.Duration-time.Minute)), mysql.TypeDatetime, 0)
	bq.lastClearTime = time.Now().Add(-clearInterval - time.Second)
	bq.clearTask(sctx.GetSessionVars().StmtCtx)
	_, ok := bq.queryTask(1)
	require.False(t, ok, "cancelled queued BRIE tasks should be garbage-collected after expiry")
}

func brieTaskInfoToResult(info *brieTaskInfo) string {
	arr := make([]string, 0, 9)
	arr = append(arr, strconv.Itoa(int(info.id)))
	arr = append(arr, info.storage)
	arr = append(arr, "Wait")
	arr = append(arr, "0")
	arr = append(arr, info.queueTime.String())
	arr = append(arr, info.execTime.String())
	arr = append(arr, info.finishTime.String())
	arr = append(arr, fmt.Sprintf("%d", info.connID))
	if len(info.message) > 0 {
		arr = append(arr, info.message)
	} else {
		arr = append(arr, "NULL")
	}
	return strings.Join(arr, ", ") + "\n"
}

func fetchShowBRIEResult(t *testing.T, e *ShowExec, brieColTypes []*types.FieldType) string {
	e.result = exec.NewFirstChunk(e)
	require.NoError(t, e.fetchShowBRIE(ast.BRIEKindBackup))
	return e.result.ToString(brieColTypes)
}

func TestFetchShowBRIE(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().User = &auth.UserIdentity{Username: "test"}
	ResetGlobalBRIEQueueForTest()

	ctx := context.Background()
	// Compose schema.
	p := parser.New()
	p.SetParserConfig(parser.ParserConfig{EnableWindowFunction: true, EnableStrictDoubleTypeCheck: true})
	stmt, err := p.ParseOneStmt("show backups", "", "")
	require.NoError(t, err)
	nodeW := resolve.NewNodeW(stmt)
	plan, err := core.BuildLogicalPlanForTest(ctx, sctx, nodeW, infoschema.MockInfoSchema([]*model.TableInfo{coretestsdk.MockSignedTable(), coretestsdk.MockUnsignedTable(), coretestsdk.MockView()}))
	require.NoError(t, err)
	schema := plan.Schema()

	// Compose executor.
	e := &ShowExec{
		BaseExecutor: exec.NewBaseExecutor(sctx, schema, 0),
		Tp:           ast.ShowBackups,
	}
	require.NoError(t, exec.Open(ctx, e))

	tp := mysql.TypeDatetime
	lateTime := types.NewTime(types.FromGoTime(time.Now().Add(-outdatedDuration.Duration+1)), tp, 0)
	brieColTypes := make([]*types.FieldType, 0, len(schema.Columns))
	for _, col := range schema.Columns {
		brieColTypes = append(brieColTypes, col.RetType)
	}

	// Register brie task info
	info1 := &brieTaskInfo{
		kind:       ast.BRIEKindBackup,
		connID:     e.Ctx().GetSessionVars().ConnectionID,
		queueTime:  lateTime,
		execTime:   lateTime,
		finishTime: lateTime,
		storage:    "noop://test/backup1",
		message:    "killed",
	}

	globalBRIEQueue.registerTask(ctx, info1)
	info1Res := brieTaskInfoToResult(info1)
	require.Equal(t, info1Res, fetchShowBRIEResult(t, e, brieColTypes))

	// Query again, this info should already have been cleaned
	require.Len(t, fetchShowBRIEResult(t, e, brieColTypes), 0)

	// Register this task again, we should be able to fetch this info
	globalBRIEQueue.registerTask(ctx, info1)
	info1Res = brieTaskInfoToResult(info1)
	require.Equal(t, info1Res, fetchShowBRIEResult(t, e, brieColTypes))

	// Query again, we should be able to fetch this info again, because we have cleared in last clearInterval
	require.Equal(t, info1Res, fetchShowBRIEResult(t, e, brieColTypes))

	// Reset clear time, we should only fetch info2 this time.
	globalBRIEQueue.lastClearTime = time.Now().Add(-clearInterval - time.Second)
	currTime := types.CurrentTime(tp)
	info2 := &brieTaskInfo{
		id:         2,
		kind:       ast.BRIEKindBackup,
		connID:     e.Ctx().GetSessionVars().ConnectionID,
		queueTime:  currTime,
		execTime:   currTime,
		finishTime: currTime,
		storage:    "noop://test/backup2",
		message:    "",
	}
	globalBRIEQueue.registerTask(ctx, info2)
	info2Res := brieTaskInfoToResult(info2)
	globalBRIEQueue.clearTask(e.Ctx().GetSessionVars().StmtCtx)
	require.Equal(t, info2Res, fetchShowBRIEResult(t, e, brieColTypes))
}

func TestBRIEBuilderOptions(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().User = &auth.UserIdentity{Username: "test"}
	is := infoschema.MockInfoSchema([]*model.TableInfo{coretestsdk.MockSignedTable(), coretestsdk.MockUnsignedTable()})
	ResetGlobalBRIEQueueForTest()
	builder := NewMockExecutorBuilderForTest(sctx, is, nil)
	ctx := context.Background()
	p := parser.New()
	p.SetParserConfig(parser.ParserConfig{EnableWindowFunction: true, EnableStrictDoubleTypeCheck: true})
	err := failpoint.Enable("github.com/pingcap/tidb/pkg/executor/modifyStore", `return("tikv")`)
	require.NoError(t, err)
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/executor/modifyStore")
	err = os.WriteFile("/tmp/keyfile", []byte(strings.Repeat("A", 128)), 0644)

	require.NoError(t, err)
	stmt, err := p.ParseOneStmt("BACKUP TABLE `a` TO 'noop://' CHECKSUM_CONCURRENCY = 4 IGNORE_STATS = 1 COMPRESSION_LEVEL = 4 COMPRESSION_TYPE = 'lz4' ENCRYPTION_METHOD = 'aes256-ctr' ENCRYPTION_KEYFILE = '/tmp/keyfile'", "", "")
	require.NoError(t, err)
	nodeW := resolve.NewNodeW(stmt)
	plan, err := core.BuildLogicalPlanForTest(ctx, sctx, nodeW, infoschema.MockInfoSchema([]*model.TableInfo{coretestsdk.MockSignedTable(), coretestsdk.MockUnsignedTable(), coretestsdk.MockView()}))
	require.NoError(t, err)
	s, ok := stmt.(*ast.BRIEStmt)
	require.True(t, ok)
	require.True(t, s.Kind == ast.BRIEKindBackup)
	for _, opt := range s.Options {
		switch opt.Tp {
		case ast.BRIEOptionChecksumConcurrency:
			require.Equal(t, uint64(4), opt.UintValue)
		case ast.BRIEOptionCompressionLevel:
			require.Equal(t, uint64(4), opt.UintValue)
		case ast.BRIEOptionIgnoreStats:
			require.Equal(t, uint64(1), opt.UintValue)
		case ast.BRIEOptionCompression:
			require.Equal(t, "lz4", opt.StrValue)
		case ast.BRIEOptionEncryptionMethod:
			require.Equal(t, "aes256-ctr", opt.StrValue)
		case ast.BRIEOptionEncryptionKeyFile:
			require.Equal(t, "/tmp/keyfile", opt.StrValue)
		}
	}
	schema := plan.Schema()
	exec := builder.buildBRIE(s, schema)
	require.NoError(t, builder.err)
	e, ok := exec.(*BRIEExec)
	require.True(t, ok)
	require.False(t, e.backupCfg.Checksum)
	require.Equal(t, uint(4), e.backupCfg.ChecksumConcurrency)
	require.Equal(t, int32(4), e.backupCfg.CompressionLevel)
	require.Equal(t, true, e.backupCfg.IgnoreStats)
	require.Equal(t, backuppb.CompressionType_LZ4, e.backupCfg.CompressionConfig.CompressionType)
	require.Equal(t, encryptionpb.EncryptionMethod_AES256_CTR, e.backupCfg.CipherInfo.CipherType)
	require.Greater(t, len(e.backupCfg.CipherInfo.CipherKey), 0)

	stmt, err = p.ParseOneStmt("RESTORE TABLE `a` FROM 'noop://' CHECKSUM_CONCURRENCY = 4 WAIT_TIFLASH_READY = 1 WITH_SYS_TABLE = 1 LOAD_STATS = 1", "", "")
	require.NoError(t, err)
	nodeW = resolve.NewNodeW(stmt)
	plan, err = core.BuildLogicalPlanForTest(ctx, sctx, nodeW, infoschema.MockInfoSchema([]*model.TableInfo{coretestsdk.MockSignedTable(), coretestsdk.MockUnsignedTable(), coretestsdk.MockView()}))
	require.NoError(t, err)
	s, ok = stmt.(*ast.BRIEStmt)
	require.True(t, ok)
	require.True(t, s.Kind == ast.BRIEKindRestore)
	for _, opt := range s.Options {
		switch opt.Tp {
		case ast.BRIEOptionChecksumConcurrency:
			require.Equal(t, uint64(4), opt.UintValue)
		case ast.BRIEOptionWaitTiflashReady:
			require.Equal(t, uint64(1), opt.UintValue)
		case ast.BRIEOptionWithSysTable:
			require.Equal(t, uint64(1), opt.UintValue)
		case ast.BRIEOptionLoadStats:
			require.Equal(t, uint64(1), opt.UintValue)
		}
	}
	schema = plan.Schema()
	exec = builder.buildBRIE(s, schema)
	require.NoError(t, builder.err)
	e, ok = exec.(*BRIEExec)
	require.True(t, ok)
	require.Equal(t, uint(4), e.restoreCfg.ChecksumConcurrency)
	require.False(t, e.restoreCfg.Checksum)
	require.True(t, e.restoreCfg.WaitTiflashReady)
	require.True(t, e.restoreCfg.WithSysTable)
	require.True(t, e.restoreCfg.LoadStats)

	// A storage query that cannot be fully decoded must not silently lose options.
	for _, query := range []string{`{"tenant":"a;private-context"}`, `{"tenant":"private-context%zz"}`} {
		stmt, err = p.ParseOneStmt("BACKUP TABLE `a` TO 's3://bucket/prefix?sse=aws:kms&sse-kms-context="+query+"'", "", "")
		require.NoError(t, err)
		builder.err = nil
		require.Nil(t, builder.buildBRIE(stmt.(*ast.BRIEStmt), schema))
		require.ErrorContains(t, builder.err, "parse storage URL query failed")
		require.NotContains(t, builder.err.Error(), "private-context")
	}

	for _, scheme := range []string{"s3", "ks3", "oss"} {
		for _, tc := range []struct{ kind, direction string }{
			{"BACKUP", "TO"},
			{"RESTORE", "FROM"},
		} {
			t.Run(tc.kind+"/"+scheme, func(t *testing.T) {
				rawURL := scheme + "://bucket/prefix?access-key=FAKE_AK&secret-access-key=FAKE_SK&region=us-east-1"
				stmt, err := p.ParseOneStmt(fmt.Sprintf("%s DATABASE * %s '%s'", tc.kind, tc.direction, rawURL), "", "")
				require.NoError(t, err)
				builder.err = nil
				built := builder.buildBRIE(stmt.(*ast.BRIEStmt), schema)
				require.NoError(t, builder.err)
				e, ok := built.(*BRIEExec)
				require.True(t, ok)
				require.Equal(t, scheme+"://bucket/prefix", e.info.storage)
				require.NotContains(t, e.info.query, "FAKE_AK")
				require.NotContains(t, e.info.query, "FAKE_SK")
				if tc.kind == "BACKUP" {
					require.Equal(t, "FAKE_AK", e.backupCfg.S3.AccessKey)
					require.Equal(t, "FAKE_SK", e.backupCfg.S3.SecretAccessKey)
					require.Equal(t, "us-east-1", e.backupCfg.S3.Region)
				} else {
					require.Equal(t, "FAKE_AK", e.restoreCfg.S3.AccessKey)
					require.Equal(t, "FAKE_SK", e.restoreCfg.S3.SecretAccessKey)
					require.Equal(t, "us-east-1", e.restoreCfg.S3.Region)
				}
			})
		}
	}

	// TOS credentials must be extracted for execution and redacted from BRIE display fields.
	stmt, err = p.ParseOneStmt("BACKUP TABLE `a` TO 'tos://bucket/prefix?region=cn-beijing&access-key=ak-1&secret-access-key=private-secret&session-token=private-token'", "", "")
	require.NoError(t, err)
	builder.err = nil
	exec = builder.buildBRIE(stmt.(*ast.BRIEStmt), schema)
	require.NoError(t, builder.err)
	e, ok = exec.(*BRIEExec)
	require.True(t, ok)
	require.Equal(t, "tos://bucket/prefix", e.backupCfg.Storage)
	require.Equal(t, "tos://bucket/prefix", e.info.storage)
	require.Equal(t, "cn-beijing", e.backupCfg.S3.Region)
	require.Equal(t, "ak-1", e.backupCfg.S3.AccessKey)
	require.Equal(t, "private-secret", e.backupCfg.S3.SecretAccessKey)
	require.Equal(t, "private-token", e.backupCfg.S3.SessionToken)
	require.NotContains(t, e.info.storage, "private-secret")
	require.NotContains(t, e.info.storage, "private-token")
	require.NotContains(t, e.info.query, "private-secret")
	require.NotContains(t, e.info.query, "private-token")
}
