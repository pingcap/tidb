// Copyright 2024 PingCAP, Inc.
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

package ttlworker_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/testkit"
<<<<<<< HEAD
	"github.com/pingcap/tidb/pkg/ttl/ttlworker"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/logutil"
=======
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/ttl/cache"
	"github.com/pingcap/tidb/pkg/ttl/session"
	"github.com/pingcap/tidb/pkg/ttl/sqlbuilder"
	"github.com/pingcap/tidb/pkg/ttl/ttlworker"
	"github.com/pingcap/tidb/pkg/types"
	semv2 "github.com/pingcap/tidb/pkg/util/sem/v2"
>>>>>>> ff2ac1b5f4e (ttl: reject stale key column bindings (#71183))
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestTTLDeleteRejectsReusedKeyName(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	dom.TTLJobManager().Stop()
	require.NoError(t, dom.TTLJobManager().WaitStopped(context.Background(), time.Minute))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table ttl_key_reuse (id int primary key clustered, other int, ts datetime) TTL=ts + interval 1 day")
	tk.MustExec("insert into ttl_key_reuse values (1,100,'2000-01-01')")
	info, err := dom.InfoSchema().TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("ttl_key_reuse"))
	require.NoError(t, err)
	tbl, err := cache.NewPhysicalTable(ast.NewCIStr("test"), info, ast.NewCIStr(""))
	require.NoError(t, err)
	expire := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	// Retain the scanned key and metadata, then reuse its SQL name for another column.
	rows := [][]types.Datum{types.MakeDatums(1)}
	tk.MustExec("insert into ttl_key_reuse values (2,1,'2000-01-01')")
	tk.MustExec("alter table ttl_key_reuse rename column id to old_id")
	tk.MustExec("alter table ttl_key_reuse rename column other to id")
	sql, err := sqlbuilder.BuildDeleteSQL(tbl, rows, expire)
	require.NoError(t, err)
	require.NoError(t, ttlworker.WithSessionForTest(dom.AdvancedSysSessionPool(), func(se session.Session) error {
		tblSe := ttlworker.NewTableSessionForTest(se, tbl, expire)
		_, retry, err := tblSe.ExecuteSQLWithCheck(context.Background(), sql)
		require.ErrorContains(t, err, "key column")
		require.False(t, retry)
		return nil
	}))
	// The DELETE may run before metadata validation, but it must be rolled back.
	tk.MustQuery("select old_id,id from ttl_key_reuse order by old_id").Check(testkit.Rows("1 100", "2 1"))
	// A refreshed binding still deletes the originally scanned row, not the later row.
	info, err = dom.InfoSchema().TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("ttl_key_reuse"))
	require.NoError(t, err)
	tbl, err = cache.NewPhysicalTable(ast.NewCIStr("test"), info, ast.NewCIStr(""))
	require.NoError(t, err)
	sql, err = sqlbuilder.BuildDeleteSQL(tbl, rows, expire)
	require.NoError(t, err)
	require.NoError(t, ttlworker.WithSessionForTest(dom.AdvancedSysSessionPool(), func(se session.Session) error {
		tblSe := ttlworker.NewTableSessionForTest(se, tbl, expire)
		_, retry, err := tblSe.ExecuteSQLWithCheck(context.Background(), sql)
		require.NoError(t, err)
		require.False(t, retry)
		return nil
	}))
	tk.MustQuery("select old_id,id from ttl_key_reuse order by old_id").Check(testkit.Rows("2 1"))
	tk.MustExec("admin check table ttl_key_reuse")
}

type fault interface {
	// shouldFault returns whether the session should fault this time.
	shouldFault() bool
}

var _ fault = &faultAfterCount{}

type faultAfterCount struct {
	faultCount int

	currentCount int
}

func (f *faultAfterCount) shouldFault() bool {
	if f.currentCount >= f.faultCount {
		return true
	}

	f.currentCount++
	return false
}

// sessionWithFault is a session which will fail to execute SQL after successfully executing several SQLs. It's designed
// to trigger every possible branch of returning error from `Execute`
type sessionWithFault struct {
	sessionctx.Context

	fault *atomic.Pointer[fault]
}

// Close implements pools.Resource
func (s *sessionWithFault) Close() {
	s.Context.(pools.Resource).Close()
}

// GetSQLExecutor implements sessionctx.Context.
func (s *sessionWithFault) GetSQLExecutor() sqlexec.SQLExecutor {
	return s
}

// Execute implements sqlexec.SQLExecutor.
func (s *sessionWithFault) Execute(ctx context.Context, sql string) ([]sqlexec.RecordSet, error) {
	if s.shouldFault(sql) {
		return nil, errors.New("fault in test")
	}
	return s.Context.GetSQLExecutor().Execute(ctx, sql)
}

// ExecuteStmt implements sqlexec.SQLExecutor.
func (s *sessionWithFault) ExecuteStmt(ctx context.Context, stmtNode ast.StmtNode) (sqlexec.RecordSet, error) {
	if s.shouldFault(stmtNode.Text()) {
		return nil, errors.New("fault in test")
	}
	return s.Context.GetSQLExecutor().ExecuteStmt(ctx, stmtNode)
}

func (s *sessionWithFault) ExecuteInternal(ctx context.Context, sql string, args ...any) (sqlexec.RecordSet, error) {
	if s.shouldFault(sql) {
		return nil, errors.New("fault in test")
	}
	return s.Context.GetSQLExecutor().ExecuteInternal(ctx, sql, args...)
}

func (s *sessionWithFault) shouldFault(sql string) bool {
	if s.fault.Load() == nil {
		return false
	}

	// as a fault implementation may have side-effect, we should always call it before checking the SQL.
	shouldFault := (*s.fault.Load()).shouldFault()

	// skip some local only sql, ref `getSession()` in `session.go`
	if strings.HasPrefix(sql, "set tidb_") || strings.HasPrefix(sql, "set @@") {
		return false
	}

	return shouldFault
}

type faultSessionPool struct {
	util.SessionPool

	fault *atomic.Pointer[fault]
}

func newFaultSessionPool(sp util.SessionPool) *faultSessionPool {
	return &faultSessionPool{
		SessionPool: sp,
		fault:       &atomic.Pointer[fault]{},
	}
}

// Get implements util.SessionPool.
func (f *faultSessionPool) Get() (pools.Resource, error) {
	resource, err := f.SessionPool.Get()
	if err != nil {
		return nil, err
	}

	return &sessionWithFault{
		Context: resource.(sessionctx.Context),
		fault:   f.fault,
	}, nil
}

// Put implements util.SessionPool.
func (f *faultSessionPool) Put(se pools.Resource) {
	f.SessionPool.Put(se.(*sessionWithFault).Context.(pools.Resource))
}

func (f *faultSessionPool) setFault(ft fault) {
	f.fault.Store(&ft)
}

func TestGetSessionWithFault(t *testing.T) {
	_, dom := testkit.CreateMockStoreAndDomain(t)

	pool := newFaultSessionPool(dom.SysSessionPool())

	for i := 0; i < 50; i++ {
		pool.setFault(&faultAfterCount{faultCount: i})
		se, err := ttlworker.GetSessionForTest(pool)
		logutil.BgLogger().Info("get session", zap.Int("error after count", i), zap.Bool("session is nil", se == nil), zap.Bool("error is nil", err == nil))
		require.True(t, se != nil || err != nil)
	}
}
