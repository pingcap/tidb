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

package bindinfo_test

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/bindinfo"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestBindingCache(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, index idx(a))")
	tk.MustExec("create global binding for select * from t using select * from t use index(idx);")
	tk.MustExec("create database tmp")
	tk.MustExec("use tmp")
	tk.MustExec("create table t(a int, b int, index idx(a))")
	tk.MustExec("create global binding for select * from t using select * from t use index(idx);")

	require.Nil(t, dom.BindingHandle().LoadFromStorageToCache(false, false))
	require.Nil(t, dom.BindingHandle().LoadFromStorageToCache(false, false))
	res := tk.MustQuery("show global bindings")
	require.Equal(t, 2, len(res.Rows()))

	tk.MustExec("drop global binding for select * from t;")
	require.Nil(t, dom.BindingHandle().LoadFromStorageToCache(false, false))
	require.Equal(t, 1, len(dom.BindingHandle().GetAllBindings()))

	t.Run("bulk removal allocations", func(t *testing.T) {
		const count = 10000
		tk := testkit.NewTestKit(t, store)
		cache := bindinfo.NewBindingCacheUpdater(&mockSessionPool{tk.Session()})
		defer cache.Close()
		rows := make([]string, 0, count)
		for i := range count {
			digest := fmt.Sprintf("bulk-binding-%d", i)
			require.NoError(t, cache.SetBinding(digest, &bindinfo.Binding{
				BindSQL:   fmt.Sprintf("SELECT * FROM tenant_%d.t", i),
				SQLDigest: digest,
			}))
			rows = append(rows, fmt.Sprintf("('select * from t', 'select * from t', 'test', 'deleted', now(), now(), '', '', 'manual', '%s', '')", digest))
		}
		tk.MustExec("INSERT INTO mysql.bind_info (original_sql, bind_sql, default_db, status, create_time, update_time, charset, collation, source, sql_digest, plan_digest) VALUES " + strings.Join(rows, ","))

		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		require.NoError(t, cache.LoadFromStorageToCache(true, false))
		runtime.ReadMemStats(&after)
		allocated := after.TotalAlloc - before.TotalAlloc
		t.Logf("allocated %d bytes loading %d deleted bindings", allocated, count)
		// Allow storage-loading overhead, but reject copying the shrinking
		// bucket for every removal (about 800 MB for this bucket).
		require.Less(t, allocated, uint64(count*32768))
		for i := range count {
			require.Nil(t, cache.GetBinding(fmt.Sprintf("bulk-binding-%d", i)))
		}
		require.Len(t, cache.GetAllBindings(), 1)
		tk.MustExec("DELETE FROM mysql.bind_info WHERE sql_digest LIKE 'bulk-binding-%'")
	})

	binding := dom.BindingHandle().GetAllBindings()[0]
	for _, test := range []struct {
		name     string
		statuses []string
		times    []string
		removed  bool
	}{
		{"recreated at same time", []string{"deleted", "enabled"}, []string{"2030-01-01 00:00:01", "2030-01-01 00:00:01"}, false},
		{"live record before equal deletion", []string{"enabled", "deleted"}, []string{"2030-01-01 00:00:01", "2030-01-01 00:00:01"}, false},
		{"latest deletion", []string{"enabled", "deleted"}, []string{"2030-01-01 00:00:01", "2030-01-01 00:00:02"}, true},
		{"latest recreation", []string{"deleted", "enabled"}, []string{"2030-01-01 00:00:01", "2030-01-01 00:00:02"}, false},
		// Full reload reconciles authoritatively with storage: if storage only has
		// a deleted record and no live record, the cached binding is removed.
		{"outdated deletion", []string{"deleted"}, []string{"2000-01-01 00:00:00"}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			cache := bindinfo.NewBindingCacheUpdater(&mockSessionPool{tk.Session()})
			defer cache.Close()
			require.NoError(t, cache.SetBinding(binding.SQLDigest, binding))
			tk.MustExec("DELETE FROM mysql.bind_info WHERE sql_digest = ?", binding.SQLDigest)
			for i, status := range test.statuses {
				tk.MustExec(`INSERT INTO mysql.bind_info
					(original_sql, bind_sql, default_db, status, create_time, update_time, charset, collation, source, sql_digest, plan_digest)
					VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
					binding.OriginalSQL, binding.BindSQL, binding.Db, status, fmt.Sprintf("2000-01-01 00:00:%02d", i), test.times[i],
					binding.Charset, binding.Collation, binding.Source, binding.SQLDigest, fmt.Sprintf("%064x", i))
			}
			require.NoError(t, cache.LoadFromStorageToCache(true, false))
			require.Equal(t, test.removed, cache.GetBinding(binding.SQLDigest) == nil)
		})
	}

	t.Run("removals free capacity before insertions", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("DELETE FROM mysql.bind_info WHERE source != 'builtin'")
		cache := bindinfo.NewBindingCacheUpdater(&mockSessionPool{tk.Session()})
		defer cache.Close()
		for _, digest := range []string{"unchanged", "deleted"} {
			require.NoError(t, cache.SetBinding(digest, &bindinfo.Binding{
				OriginalSQL: binding.OriginalSQL,
				BindSQL:     binding.BindSQL,
				Db:          binding.Db,
				Status:      binding.Status,
				CreateTime:  binding.CreateTime,
				UpdateTime:  binding.UpdateTime,
				Charset:     binding.Charset,
				Collation:   binding.Collation,
				ID:          binding.ID,
				SQLDigest:   digest,
			}))
		}
		quota := cache.GetMemUsage()
		oldQuota := tk.MustQuery("SELECT @@global.tidb_mem_quota_binding_cache").Rows()[0][0].(string)
		defer tk.MustExec("SET GLOBAL tidb_mem_quota_binding_cache = " + oldQuota)
		tk.MustExec(fmt.Sprintf("SET GLOBAL tidb_mem_quota_binding_cache = %d", quota))
		// Retaining the hot deleted binding during admission would evict the
		// cold unchanged binding, even though the final live set fits the quota.
		for range 8192 {
			cache.GetBinding("deleted")
		}
		time.Sleep(100 * time.Millisecond) // let Ristretto process the access counts
		for _, row := range []struct{ digest, status, updateTime string }{
			{"unchanged", "enabled", binding.UpdateTime.String()},
			{"deleted", "deleted", "2030-01-01 00:00:00"},
			{"inserted", "enabled", "2030-01-01 00:00:01"},
		} {
			tk.MustExec(`INSERT INTO mysql.bind_info
				(original_sql, bind_sql, default_db, status, create_time, update_time, charset, collation, source, sql_digest, plan_digest)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				binding.OriginalSQL, binding.BindSQL, binding.Db, row.status, binding.CreateTime.String(), row.updateTime,
				binding.Charset, binding.Collation, binding.Source, row.digest, binding.PlanDigest)
		}
		require.NoError(t, cache.LoadFromStorageToCache(true, false))
		require.Nil(t, cache.GetBinding("deleted"))
		require.NotNil(t, cache.GetBinding("inserted"))
		require.NotNil(t, cache.GetBinding("unchanged"))
		// The unchanged binding is outside the incremental reload window and
		// cannot be recovered by another poll if it was evicted above.
		require.NoError(t, cache.LoadFromStorageToCache(false, false))
		require.Len(t, cache.GetAllBindings(), 2)
	})
}

func TestBindingCacheBatchReload(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	queries := make([]string, 3)
	digests := make([]string, 3)
	for i, db := range []string{"batch_a", "batch_b", "batch_c"} {
		tk.MustExec("create database " + db)
		tk.MustExec("create table " + db + ".t(a int, b int, key idx_a(a), key idx_b(b))")
		queries[i] = fmt.Sprintf("select * from %s.t where a=1 and b=2", db)
		tk.MustExec("create global binding for " + queries[i] + " using " +
			fmt.Sprintf("select /*+ use_index(t, idx_a) */ * from %s.t where a=1 and b=2", db))
		stmt, err := parser.New().ParseOneStmt(queries[i], "", "")
		require.NoError(t, err)
		_, digests[i] = bindinfo.NormalizeStmtForBinding(stmt, "", false)
	}

	// Storage now contains both a deletion and a later recreation of A.
	tk.MustExec("drop global binding for " + queries[0])
	tk.MustExec("create global binding for " + queries[0] + " using " +
		"select /*+ use_index(t, idx_b) */ * from batch_a.t where a=1 and b=2")
	tk.MustExec(fmt.Sprintf("drop global binding for sql digest '%s', '%s'", digests[1], digests[2]))
	for _, fullLoad := range []bool{true, false} {
		// Also exercise selecting a recreation without an existing cached entry.
		dom.BindingHandle().RemoveBinding(digests[0])
		require.NoError(t, dom.BindingHandle().LoadFromStorageToCache(fullLoad, false))
		tk.MustUseIndex(queries[0], "idx_b")
		tk.MustQuery("select @@last_plan_from_binding").Check(testkit.Rows("1"))
		require.NotNil(t, dom.BindingHandle().GetBinding(digests[0]))
		for i := 1; i < len(queries); i++ {
			tk.MustQuery(queries[i])
			tk.MustQuery("select @@last_plan_from_binding").Check(testkit.Rows("0"))
			require.Nil(t, dom.BindingHandle().GetBinding(digests[i]))
		}
	}
}

type toggleableSessionPool struct {
	*mockSessionPool
	fail  bool
	onGet func()
}

func (p *toggleableSessionPool) Get() (pools.Resource, error) {
	if p.onGet != nil {
		p.onGet()
	}
	if p.fail {
		return nil, fmt.Errorf("injected storage unavailable error")
	}
	return p.mockSessionPool.Get()
}

func TestBindingReloadAndSyncLagRecoveryAfterGC(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_gc_repro(a int, b int, key idx_a(a), key idx_b(b))")

	digestOf := func(sql string) string {
		stmt, err := parser.New().ParseOneStmt(sql, "", "")
		require.NoError(t, err)
		_, d := bindinfo.NormalizeStmtForBinding(stmt, "test", false)
		return d
	}

	query := "select * from t_gc_repro where a = 1"
	createSQL := "create global binding for " + query + " using select /*+ use_index(t_gc_repro, idx_a) */ * from t_gc_repro where a = 1"
	sqlDigest := digestOf(query)

	dropAndGC := func(q, d string) {
		tk.MustExec("drop global binding for " + q)
		tk.MustExec("update mysql.bind_info set update_time = '2000-01-01 00:00:00' where sql_digest = ?", d)
		require.NoError(t, dom.BindingHandle().GCBinding())
		tk.MustQuery("select count(*) from mysql.bind_info where sql_digest = ?", d).Check(testkit.Rows("0"))
	}

	t.Run("ADMIN RELOAD BINDINGS clears GCd binding without evicting failed preparation", func(t *testing.T) {
		tk.MustExec(createSQL)
		origBinding := dom.BindingHandle().GetBinding(sqlDigest)
		require.NotNil(t, origBinding)

		// Live storage row failing prepareHints must not be evicted or overwritten on full reload.
		origBindSQL := tk.MustQuery("select bind_sql from mysql.bind_info where sql_digest = ?", sqlDigest).Rows()[0][0].(string)
		tk.MustExec("update mysql.bind_info set bind_sql = 'select /*+ non_exist_hint() */ * from test.t_gc_repro where a = 1' where sql_digest = ?", sqlDigest)
		tk.MustExec("admin reload bindings")
		afterReload := dom.BindingHandle().GetBinding(sqlDigest)
		require.Same(t, origBinding, afterReload)
		require.Equal(t, origBindSQL, afterReload.BindSQL)
		tk.MustExec("update mysql.bind_info set bind_sql = ? where sql_digest = ?", origBindSQL, sqlDigest)

		tk.MustExec("delete from mysql.bind_info where sql_digest = ?", sqlDigest)
		tk.MustExec("admin reload bindings")
		require.Nil(t, dom.BindingHandle().GetBinding(sqlDigest))
		tk.MustQuery("show global bindings").Check(testkit.Rows())
		tk.MustQuery(query)
		tk.MustQuery("select @@last_plan_from_binding").Check(testkit.Rows("0"))
	})

	t.Run("background sync reconciles GCd bindings without full reload, loop, or user-path blocking", func(t *testing.T) {
		lease := bindinfo.Lease
		require.Greater(t, lease, time.Duration(0))

		queryKeep := "select * from t_gc_repro where b = 2"
		createKeepSQL := "create global binding for " + queryKeep + " using select /*+ use_index(t_gc_repro, idx_b) */ * from t_gc_repro where b = 2"
		sqlDigestKeep := digestOf(queryKeep)
		queryNew := "select a from t_gc_repro where a = 2"
		createNewSQL := "create global binding for " + queryNew + " using select /*+ use_index(t_gc_repro, idx_a) */ a from t_gc_repro where a = 2"
		sqlDigestNew := digestOf(queryNew)

		now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
		nodeBTK := testkit.NewTestKit(t, store)
		pool := &toggleableSessionPool{mockSessionPool: &mockSessionPool{nodeBTK.Session()}}
		nodeB := bindinfo.NewBindingCacheUpdater(pool)
		defer nodeB.Close()
		bindinfo.SetSyncClockForTest(nodeB, func() time.Time { return now })

		fullLoads, reconciles, prepareCount := 0, 0, 0
		bindinfo.SetSyncObserverForTest(nodeB, func(fullLoad, reconcileDeleted bool) {
			if fullLoad {
				fullLoads++
			}
			if reconcileDeleted {
				reconciles++
			}
		})
		var onPrepare func()
		bindinfo.SetPrepareHintsObserverForTest(nodeBTK.Session(), func(_ *bindinfo.Binding) {
			prepareCount++
			if onPrepare != nil {
				onPrepare()
			}
		})
		defer bindinfo.SetPrepareHintsObserverForTest(nodeBTK.Session(), nil)

		tk.MustExec("delete from mysql.bind_info where source != 'builtin'")
		tk.MustExec("admin reload bindings")
		tk.MustExec(createSQL)
		tk.MustExec(createKeepSQL)

		require.NoError(t, nodeB.LoadFromStorageToCache(true, false))
		require.Equal(t, 1, fullLoads)
		require.Equal(t, 2, prepareCount)
		keptBinding := nodeB.GetBinding(sqlDigestKeep)
		keptBinding.UpdateLastUsedAt()
		dropAndGC(query, sqlDigest)

		// Within threshold (4*Lease): stays incremental.
		prepareCount = 0
		now = now.Add(4 * lease)
		require.NoError(t, nodeB.SyncFromStorageToCache())
		require.Equal(t, 0, reconciles)
		require.Zero(t, prepareCount)
		require.NotNil(t, nodeB.GetBinding(sqlDigest))

		// Past threshold: user incremental refresh must not reconcile or advance baseline.
		now = now.Add(5 * lease)
		require.NoError(t, nodeB.LoadFromStorageToCache(false, false))
		require.Equal(t, 0, reconciles)
		require.NotNil(t, nodeB.GetBinding(sqlDigest))

		// Next background tick reconciles deletions without full reload or re-preparing keptBinding.
		now = now.Add(lease)
		require.NoError(t, nodeB.SyncFromStorageToCache())
		require.Equal(t, 1, fullLoads)
		require.Equal(t, 1, reconciles)
		require.Zero(t, prepareCount)
		require.Nil(t, nodeB.GetBinding(sqlDigest))
		require.Same(t, keptBinding, nodeB.GetBinding(sqlDigestKeep))
		require.NotNil(t, keptBinding.UsageInfo.LastUsedAt.Load())

		// Failed background sync preserves baseline; recovery evicts GC'd binding and loads new one.
		tk.MustExec(createSQL)
		now = now.Add(lease)
		require.NoError(t, nodeB.SyncFromStorageToCache())
		dropAndGC(query, sqlDigest)
		tk.MustExec(createNewSQL)
		prepareCount = 0
		pool.fail = true
		now = now.Add(5 * lease)
		require.Error(t, nodeB.SyncFromStorageToCache())
		pool.fail = false
		require.NoError(t, nodeB.SyncFromStorageToCache())
		require.Equal(t, 1, fullLoads)
		require.Equal(t, 2, reconciles)
		require.Equal(t, 1, prepareCount)
		require.Nil(t, nodeB.GetBinding(sqlDigest))
		require.NotNil(t, nodeB.GetBinding(sqlDigestNew))
		dropAndGC(queryNew, sqlDigestNew)

		// Slow full load (12*Lease) triggers one fast digest-only reconcile, not a full-reload loop.
		tk.MustExec(createSQL)
		nodeB.RemoveBinding(sqlDigest, sqlDigestKeep)
		onPrepare = func() { now = now.Add(6 * lease) }
		require.NoError(t, nodeB.LoadFromStorageToCache(true, false))
		onPrepare = nil
		require.Equal(t, 2, fullLoads)
		dropAndGC(query, sqlDigest)

		prepareCount = 0
		now = now.Add(lease)
		require.NoError(t, nodeB.SyncFromStorageToCache())
		require.Equal(t, 2, fullLoads)
		require.Equal(t, 3, reconciles)
		require.Zero(t, prepareCount)
		require.Nil(t, nodeB.GetBinding(sqlDigest))

		// Steady-state 1*Lease ticks well past GC retention: zero extra full loads or reconciliations.
		for range 30 {
			now = now.Add(lease)
			require.NoError(t, nodeB.SyncFromStorageToCache())
		}
		require.Equal(t, 2, fullLoads)
		require.Equal(t, 3, reconciles)
		require.Zero(t, prepareCount)

		// Persistently slow storage obeys cooldown, preserves deferred reconcile across failure,
		// and never promotes to full load over 20 slow ticks.
		tk.MustExec(createSQL)
		now = now.Add(5 * lease)
		pool.onGet = func() { now = now.Add(5 * lease) }
		require.NoError(t, nodeB.SyncFromStorageToCache())
		pool.onGet = nil
		dropAndGC(query, sqlDigest)
		for range 4 {
			now = now.Add(lease)
			require.NoError(t, nodeB.SyncFromStorageToCache())
			require.Equal(t, 4, reconciles)
			require.NotNil(t, nodeB.GetBinding(sqlDigest))
		}
		pool.fail = true
		now = now.Add(lease)
		require.Error(t, nodeB.SyncFromStorageToCache())
		pool.fail = false
		now = now.Add(lease)
		require.NoError(t, nodeB.SyncFromStorageToCache())
		require.Equal(t, 5, reconciles)
		require.Nil(t, nodeB.GetBinding(sqlDigest))

		prepareCount = 0
		pool.onGet = func() { now = now.Add(4 * lease) }
		for range 20 {
			now = now.Add(lease)
			require.NoError(t, nodeB.SyncFromStorageToCache())
		}
		pool.onGet = nil
		require.Equal(t, 2, fullLoads)
		require.LessOrEqual(t, reconciles-5, 10)
		require.Zero(t, prepareCount)

		// Empty-cache lag sync skips reconciliation without arming cooldown, so a slow
		// empty-cache load that introduces a binding still reconciles immediately next tick.
		nodeB.RemoveBinding(sqlDigestKeep)
		require.Empty(t, nodeB.GetAllBindings())
		now = now.Add(5 * lease)
		tk.MustExec(createSQL)
		reconcilesBeforeEmptyLag := reconciles
		onPrepare = func() { now = now.Add(5 * lease) }
		require.NoError(t, nodeB.SyncFromStorageToCache())
		onPrepare = nil
		require.Equal(t, reconcilesBeforeEmptyLag, reconciles)
		require.NotNil(t, nodeB.GetBinding(sqlDigest))

		dropAndGC(query, sqlDigest)
		now = now.Add(lease)
		require.NoError(t, nodeB.SyncFromStorageToCache())
		require.Equal(t, reconcilesBeforeEmptyLag+1, reconciles)
		require.Nil(t, nodeB.GetBinding(sqlDigest))

		// Live row with NULL sql_digest is preserved across lag reconciliation and evicted once deleted.
		tk.MustExec(`INSERT INTO mysql.bind_info
			(original_sql, bind_sql, default_db, status, create_time, update_time, charset, collation, source, sql_digest, plan_digest)
			VALUES ('select * from test . t_gc_repro where a = ?', 'SELECT * FROM test.t_gc_repro WHERE a = 1', 'test', 'enabled', NOW(), NOW(), '', '', 'manual', NULL, NULL)`)
		now = now.Add(lease)
		require.NoError(t, nodeB.SyncFromStorageToCache())
		require.NotNil(t, nodeB.GetBinding(""))
		now = now.Add(5 * lease)
		require.NoError(t, nodeB.SyncFromStorageToCache())
		require.Equal(t, reconcilesBeforeEmptyLag+2, reconciles)
		require.NotNil(t, nodeB.GetBinding(""))
		tk.MustExec("DELETE FROM mysql.bind_info WHERE sql_digest IS NULL AND source != 'builtin'")
		now = now.Add(5 * lease)
		require.NoError(t, nodeB.SyncFromStorageToCache())
		require.Equal(t, reconcilesBeforeEmptyLag+3, reconciles)
		require.Nil(t, nodeB.GetBinding(""))
	})

	t.Run("full load reuses unchanged cached bindings", func(t *testing.T) {
		tk.MustExec("delete from mysql.bind_info where source != 'builtin'")
		tk.MustExec("admin reload bindings")
		query2 := "select a from t_gc_repro where b = 1"
		sqlDigest2 := digestOf(query2)
		tk.MustExec(createSQL)
		tk.MustExec("create global binding for " + query2 + " using " + query2)

		nodeBTK := testkit.NewTestKit(t, store)
		prepareCount := 0
		bindinfo.SetPrepareHintsObserverForTest(nodeBTK.Session(), func(_ *bindinfo.Binding) { prepareCount++ })
		defer bindinfo.SetPrepareHintsObserverForTest(nodeBTK.Session(), nil)
		nodeB := bindinfo.NewBindingCacheUpdater(&mockSessionPool{nodeBTK.Session()})
		defer nodeB.Close()

		require.NoError(t, nodeB.LoadFromStorageToCache(true, false))
		require.Equal(t, 2, prepareCount)
		c1, c2 := nodeB.GetBinding(sqlDigest), nodeB.GetBinding(sqlDigest2)
		c1.UpdateLastUsedAt()

		// Warm full load skips prepareHints for both unchanged bindings (including hintless c2).
		prepareCount = 0
		require.NoError(t, nodeB.LoadFromStorageToCache(true, false))
		require.Zero(t, prepareCount)
		require.Same(t, c1, nodeB.GetBinding(sqlDigest))
		require.Same(t, c2, nodeB.GetBinding(sqlDigest2))
		require.NotNil(t, c1.UsageInfo.LastUsedAt.Load())

		// Changing one binding or seeding an unprepared entry (Hint == nil) re-prepares only that row.
		tk.MustExec("set binding disabled for " + query)
		unprepared := *c2
		unprepared.Hint = nil
		require.NoError(t, nodeB.SetBinding(sqlDigest2, &unprepared))
		prepareCount = 0
		require.NoError(t, nodeB.LoadFromStorageToCache(true, false))
		require.Equal(t, 2, prepareCount)
		require.Equal(t, bindinfo.StatusDisabled, nodeB.GetBinding(sqlDigest).Status)
		require.NotNil(t, nodeB.GetBinding(sqlDigest2).Hint)
	})
}

// TestConcurrentBindingCacheReloadAndMatch mirrors the hot-binding repro:
// keep a small set of digests hot while repeatedly reloading many bindings from storage.
func TestConcurrentBindingCacheReloadAndMatch(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	const (
		bindingCount = 24
		hotCount     = 3
		workerCount  = 8
		testDuration = 20 * time.Second
	)

	type hotBindingLookup struct {
		noDBDigest string
		tableNames []*ast.TableName
	}

	parser4Test := parser.New()
	hotLookups := make([]hotBindingLookup, 0, hotCount)
	for i := 0; i < bindingCount; i++ {
		tableName := fmt.Sprintf("binding_hot_%02d", i)
		tk.MustExec(fmt.Sprintf("create table %s (a int, b int, key idx_a(a), key idx_b(b), key idx_ab(a, b))", tableName))

		originSQL := fmt.Sprintf("select * from %s where a = 1 and b = 1", tableName)
		bindSQL := fmt.Sprintf("select /*+ use_index(%s, idx_a) */ * from %s where a = 1 and b = 1", tableName, tableName)
		tk.MustExec(fmt.Sprintf("create global binding for %s using %s", originSQL, bindSQL))

		if i < hotCount {
			stmt, err := parser4Test.ParseOneStmt(fmt.Sprintf("select * from test.%s where a = 1 and b = 1", tableName), "", "")
			require.NoError(t, err)

			_, noDBDigest := bindinfo.NormalizeStmtForBinding(stmt, "", true)
			hotLookups = append(hotLookups, hotBindingLookup{
				noDBDigest: noDBDigest,
				tableNames: bindinfo.CollectTableNames(stmt),
			})
		}
	}
	require.Len(t, tk.MustQuery("show global bindings").Rows(), bindingCount)

	bindHandle := dom.BindingHandle()
	require.NoError(t, bindHandle.LoadFromStorageToCache(true, false))

	workers := make([]*testkit.TestKit, 0, workerCount)
	for i := 0; i < workerCount; i++ {
		worker := testkit.NewTestKit(t, store)
		worker.MustExec("use test")
		lookup := hotLookups[i%len(hotLookups)]
		binding, matched := bindHandle.MatchingBinding(worker.Session(), lookup.noDBDigest, lookup.tableNames)
		require.True(t, matched)
		require.NotNil(t, binding)
		workers = append(workers, worker)
	}

	ctx, cancel := context.WithTimeout(context.Background(), testDuration)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	start := make(chan struct{})
	setErr := func(err error) {
		if err == nil {
			return
		}
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	for range 2 {
		wg.Go(func() {
			<-start
			for ctx.Err() == nil {
				setErr(bindHandle.LoadFromStorageToCache(false, false))
			}
		})
	}

	runMatchWorker := func(worker *testkit.TestKit, lookup hotBindingLookup) func() {
		return func() {
			<-start
			matchCount := 0
			for ctx.Err() == nil {
				binding, matched := bindHandle.MatchingBinding(worker.Session(), lookup.noDBDigest, lookup.tableNames)
				if !matched || binding == nil {
					setErr(fmt.Errorf("hot binding lookup missed after %d successful matches", matchCount))
					return
				}
				matchCount++
			}
		}
	}

	for i, worker := range workers {
		lookup := hotLookups[i%len(hotLookups)]
		wg.Go(runMatchWorker(worker, lookup))
	}

	close(start)
	wg.Wait()

	require.NoError(t, firstErr)
	require.Len(t, tk.MustQuery("show global bindings").Rows(), bindingCount)
}

func TestBindingLastUpdateTime(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t0;")
	tk.MustExec("create table t0(a int, key(a));")
	tk.MustExec("create global binding for select * from t0 using select * from t0 use index(a);")
	tk.MustExec("admin reload bindings;")

	bindHandle := bindinfo.NewBindingHandle(&mockSessionPool{tk.Session()})
	err := bindHandle.LoadFromStorageToCache(true, false)
	require.NoError(t, err)
	stmt, err := parser.New().ParseOneStmt("select * from test . t0", "", "")
	require.NoError(t, err)

	_, noDBDigest := bindinfo.NormalizeStmtForBinding(stmt, "", true)
	binding, matched := bindHandle.MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
	require.True(t, matched)
	updateTime := binding.UpdateTime.String()

	rows1 := tk.MustQuery("show status like 'last_plan_binding_update_time';").Rows()
	updateTime1 := rows1[0][1]
	require.Equal(t, updateTime, updateTime1)

	rows2 := tk.MustQuery("show session status like 'last_plan_binding_update_time';").Rows()
	updateTime2 := rows2[0][1]
	require.Equal(t, updateTime, updateTime2)
	tk.MustQuery(`show global status like 'last_plan_binding_update_time';`).Check(testkit.Rows())
}

func TestBindingLastUpdateTimeWithInvalidBind(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)

	rows0 := tk.MustQuery("show status like 'last_plan_binding_update_time';").Rows()
	updateTime0 := rows0[0][1]
	require.Equal(t, updateTime0, "0000-00-00 00:00:00")

	tk.MustExec("insert into mysql.bind_info (original_sql, bind_sql, default_db, status, create_time, update_time, charset, collation, source, sql_digest, plan_digest) values('select * from `test` . `t`', 'invalid_binding', 'test', 'enabled', '2000-01-01 09:00:00', '2000-01-01 09:00:00', '', '','" +
		bindinfo.SourceManual + "', '', '')")
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("admin reload bindings;")

	rows2 := tk.MustQuery("show global bindings").Rows()
	require.Len(t, rows2, 0)
}

func TestBindParse(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("create table t(i int)")
	tk.MustExec("create index index_t on t(i)")

	originSQL := "select * from `test` . `t`"
	bindSQL := "select * from `test` . `t` use index(index_t)"
	defaultDb := "test"
	status := bindinfo.StatusEnabled
	charset := "utf8mb4"
	collation := "utf8mb4_bin"
	source := bindinfo.SourceManual
	_, digest := parser.NormalizeDigestForBinding(originSQL)
	mockDigest := digest.String()
	sql := fmt.Sprintf(`INSERT INTO mysql.bind_info(original_sql,bind_sql,default_db,status,create_time,update_time,charset,collation,source, sql_digest, plan_digest) VALUES ('%s', '%s', '%s', '%s', NOW(), NOW(),'%s', '%s', '%s', '%s', '%s')`,
		originSQL, bindSQL, defaultDb, status, charset, collation, source, mockDigest, mockDigest)
	tk.MustExec(sql)
	bindHandle := bindinfo.NewBindingHandle(&mockSessionPool{tk.Session()})
	err := bindHandle.LoadFromStorageToCache(true, false)
	require.NoError(t, err)
	require.Equal(t, 1, len(bindHandle.GetAllBindings()))

	stmt, err := parser.New().ParseOneStmt("select * from test . t", "", "")
	require.NoError(t, err)
	_, noDBDigest := bindinfo.NormalizeStmtForBinding(stmt, "", true)
	binding, matched := bindHandle.MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
	require.True(t, matched)
	require.Equal(t, "select * from `test` . `t`", binding.OriginalSQL)
	require.Equal(t, "select * from `test` . `t` use index(index_t)", binding.BindSQL)
	require.Equal(t, "test", binding.Db)
	require.Equal(t, bindinfo.StatusEnabled, binding.Status)
	require.Equal(t, "utf8mb4", binding.Charset)
	require.Equal(t, "utf8mb4_bin", binding.Collation)
	require.NotNil(t, binding.CreateTime)
	require.NotNil(t, binding.UpdateTime)

	dur, err := binding.UpdateTime.GoTime(time.Local)
	require.NoError(t, err)
	require.GreaterOrEqual(t, int64(time.Since(dur)), int64(0))

	// Test fields with quotes or slashes.
	sql = `CREATE GLOBAL BINDING FOR  select * from t where i BETWEEN "a" and "b" USING select * from t use index(index_t) where i BETWEEN "a\nb\rc\td\0e" and 'x'`
	tk.MustExec(sql)
	tk.MustExec(`DROP global binding for select * from t use index(idx) where i BETWEEN "a\nb\rc\td\0e" and "x"`)

	// Test SetOprStmt.
	tk.MustExec(`create binding for select * from t union all select * from t using select * from t use index(index_t) union all select * from t use index()`)
	tk.MustExec(`drop binding for select * from t union all select * from t using select * from t use index(index_t) union all select * from t use index()`)
	tk.MustExec(`create binding for select * from t INTERSECT select * from t using select * from t use index(index_t) INTERSECT select * from t use index()`)
	tk.MustExec(`drop binding for select * from t INTERSECT select * from t using select * from t use index(index_t) INTERSECT select * from t use index()`)
	tk.MustExec(`create binding for select * from t EXCEPT select * from t using select * from t use index(index_t) EXCEPT select * from t use index()`)
	tk.MustExec(`drop binding for select * from t EXCEPT select * from t using select * from t use index(index_t) EXCEPT select * from t use index()`)
	tk.MustExec(`create binding for (select * from t) union all (select * from t) using (select * from t use index(index_t)) union all (select * from t use index())`)
	tk.MustExec(`drop binding for (select * from t) union all (select * from t) using (select * from t use index(index_t)) union all (select * from t use index())`)

	// Test Update / Delete.
	tk.MustExec("create table t1(a int, b int, c int, key(b), key(c))")
	tk.MustExec("create table t2(a int, b int, c int, key(b), key(c))")
	tk.MustExec("create binding for delete from t1 where b = 1 and c > 1 using delete /*+ use_index(t1, c) */ from t1 where b = 1 and c > 1")
	tk.MustExec("drop binding for delete from t1 where b = 1 and c > 1 using delete /*+ use_index(t1, c) */ from t1 where b = 1 and c > 1")
	tk.MustExec("create binding for delete t1, t2 from t1 inner join t2 on t1.b = t2.b where t1.c = 1 using delete /*+ hash_join(t1, t2), use_index(t1, c) */ t1, t2 from t1 inner join t2 on t1.b = t2.b where t1.c = 1")
	tk.MustExec("drop binding for delete t1, t2 from t1 inner join t2 on t1.b = t2.b where t1.c = 1 using delete /*+ hash_join(t1, t2), use_index(t1, c) */ t1, t2 from t1 inner join t2 on t1.b = t2.b where t1.c = 1")
	tk.MustExec("create binding for update t1 set a = 1 where b = 1 and c > 1 using update /*+ use_index(t1, c) */ t1 set a = 1 where b = 1 and c > 1")
	tk.MustExec("drop binding for update t1 set a = 1 where b = 1 and c > 1 using update /*+ use_index(t1, c) */ t1 set a = 1 where b = 1 and c > 1")
	tk.MustExec("create binding for update t1, t2 set t1.a = 1 where t1.b = t2.b using update /*+ inl_join(t1) */ t1, t2 set t1.a = 1 where t1.b = t2.b")
	tk.MustExec("drop binding for update t1, t2 set t1.a = 1 where t1.b = t2.b using update /*+ inl_join(t1) */ t1, t2 set t1.a = 1 where t1.b = t2.b")
	// Test Insert / Replace.
	tk.MustExec("create binding for insert into t1 select * from t2 where t2.b = 1 and t2.c > 1 using insert into t1 select /*+ use_index(t2,c) */ * from t2 where t2.b = 1 and t2.c > 1")
	tk.MustExec("drop binding for insert into t1 select * from t2 where t2.b = 1 and t2.c > 1 using insert into t1 select /*+ use_index(t2,c) */ * from t2 where t2.b = 1 and t2.c > 1")
	tk.MustExec("create binding for replace into t1 select * from t2 where t2.b = 1 and t2.c > 1 using replace into t1 select /*+ use_index(t2,c) */ * from t2 where t2.b = 1 and t2.c > 1")
	tk.MustExec("drop binding for replace into t1 select * from t2 where t2.b = 1 and t2.c > 1 using replace into t1 select /*+ use_index(t2,c) */ * from t2 where t2.b = 1 and t2.c > 1")
	err = tk.ExecToErr("create binding for insert into t1 values(1,1,1) using insert into t1 values(1,1,1)")
	require.Equal(t, "create binding only supports INSERT / REPLACE INTO SELECT", err.Error())
	err = tk.ExecToErr("create binding for replace into t1 values(1,1,1) using replace into t1 values(1,1,1)")
	require.Equal(t, "create binding only supports INSERT / REPLACE INTO SELECT", err.Error())

	// Test errors.
	tk.MustExec(`drop table if exists t1`)
	tk.MustExec("create table t1(i int, s varchar(20))")
	_, err = tk.Exec("create global binding for select * from t using select * from t1 use index for join(index_t)")
	require.NotNil(t, err, "err %v", err)
}

func TestSetBindingStatus(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, index idx_a(a))")
	tk.MustQuery("show global bindings").Check(testkit.Rows())
	tk.MustExec("create global binding for select * from t where a > 10 using select /*+ USE_INDEX(t, idx_a) */ * from t where a > 10")
	rows := tk.MustQuery("show global bindings").Rows()
	require.Len(t, rows, 1)
	require.Equal(t, bindinfo.StatusEnabled, rows[0][3])
	tk.MustExec("select * from t where a > 10")
	tk.MustQuery("select @@last_plan_from_binding").Check(testkit.Rows("1"))

	tk.MustExec("set binding disabled for select * from t where a > 10")
	rows = tk.MustQuery("show global bindings").Rows()
	require.Len(t, rows, 1)
	require.Equal(t, bindinfo.StatusDisabled, rows[0][3])
	tk.MustExec("select * from t where a > 10")
	tk.MustQuery("select @@last_plan_from_binding").Check(testkit.Rows("0"))

	tk.MustExec("set binding enabled for select * from t where a > 10")
	rows = tk.MustQuery("show global bindings").Rows()
	require.Len(t, rows, 1)
	require.Equal(t, bindinfo.StatusEnabled, rows[0][3])

	tk.MustExec("set binding disabled for select * from t where a > 10")
	tk.MustExec("create global binding for select * from t where a > 10 using select * from t where a > 10")
	rows = tk.MustQuery("show global bindings").Rows()
	require.Len(t, rows, 1)
	require.Equal(t, bindinfo.StatusEnabled, rows[0][3])
	tk.MustExec("select * from t where a > 10")
	tk.MustQuery("select @@last_plan_from_binding").Check(testkit.Rows("1"))

	tk.MustExec("set binding disabled for select * from t where a > 10 using select * from t where a > 10")
	rows = tk.MustQuery("show global bindings").Rows()
	require.Len(t, rows, 1)
	require.Equal(t, bindinfo.StatusDisabled, rows[0][3])
	tk.MustExec("select * from t where a > 10")
	tk.MustQuery("select @@last_plan_from_binding").Check(testkit.Rows("0"))

	tk.MustExec("set binding enabled for select * from t where a > 10 using select * from t where a > 10")
	rows = tk.MustQuery("show global bindings").Rows()
	require.Len(t, rows, 1)
	require.Equal(t, bindinfo.StatusEnabled, rows[0][3])

	tk.MustExec("set binding disabled for select * from t where a > 10 using select * from t where a > 10")
	tk.MustExec("drop global binding for select * from t where a > 10 using select * from t where a > 10")
	rows = tk.MustQuery("show global bindings").Rows()
	require.Len(t, rows, 0)
}

func TestSetBindingStatusWithoutBindingInCache(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, index idx_a(a))")
	utilCleanBindingEnv(tk)
	tk.MustQuery("show global bindings").Check(testkit.Rows())

	// Simulate creating bindings on other machines
	_, sqlDigest := parser.NormalizeDigestForBinding("select * from `test` . `t` where `a` > ?")
	tk.MustExec("insert into mysql.bind_info (original_sql, bind_sql, default_db, status, create_time, update_time, charset, collation, source, sql_digest, plan_digest) values('select * from `test` . `t` where `a` > ?', 'SELECT /*+ USE_INDEX(`t` `idx_a`)*/ * FROM `test`.`t` WHERE `a` > 10', 'test', 'enabled', '2000-01-02 09:00:00', '2000-01-02 09:00:00', '', '','" +
		bindinfo.SourceManual + "', '" + sqlDigest.String() + "', '')")
	tk.MustExec("set binding disabled for select * from t where a > 10")
	tk.MustExec("admin reload bindings")
	rows := tk.MustQuery("show global bindings").Rows()
	require.Len(t, rows, 1)
	require.Equal(t, bindinfo.StatusDisabled, rows[0][3])

	// clear the mysql.bind_info
	utilCleanBindingEnv(tk)

	// Simulate creating bindings on other machines
	tk.MustExec("insert into mysql.bind_info (original_sql, bind_sql, default_db, status, create_time, update_time, charset, collation, source, sql_digest, plan_digest) values('select * from `test` . `t` where `a` > ?', 'SELECT * FROM `test`.`t` WHERE `a` > 10', 'test', 'disabled', '2000-01-02 09:00:00', '2000-01-02 09:00:00', '', '','" +
		bindinfo.SourceManual + "', '" + sqlDigest.String() + "', '')")
	tk.MustExec("set binding enabled for select * from t where a > 10")
	tk.MustExec("admin reload bindings")
	rows = tk.MustQuery("show global bindings").Rows()
	require.Len(t, rows, 1)
	require.Equal(t, bindinfo.StatusEnabled, rows[0][3])

	utilCleanBindingEnv(tk)
}

var testSQLs = []struct {
	createSQL   string
	overlaySQL  string
	querySQL    string
	originSQL   string
	bindSQL     string
	dropSQL     string
	memoryUsage float64
}{
	{
		createSQL:   "binding for select * from t where i>100 using select * from t use index(index_t) where i>100",
		overlaySQL:  "binding for select * from t where i>99 using select * from t use index(index_t) where i>99",
		querySQL:    "select * from t where i          >      30.0",
		originSQL:   "select * from `test` . `t` where `i` > ?",
		bindSQL:     "SELECT * FROM `test`.`t` USE INDEX (`index_t`) WHERE `i` > 99",
		dropSQL:     "binding for select * from t where i>100",
		memoryUsage: float64(167),
	},
	{
		createSQL:   "binding for select * from t union all select * from t using select * from t use index(index_t) union all select * from t use index()",
		overlaySQL:  "",
		querySQL:    "select * from t union all         select * from t",
		originSQL:   "select * from `test` . `t` union all select * from `test` . `t`",
		bindSQL:     "SELECT * FROM `test`.`t` USE INDEX (`index_t`) UNION ALL SELECT * FROM `test`.`t` USE INDEX ()",
		dropSQL:     "binding for select * from t union all select * from t",
		memoryUsage: float64(237),
	},
	{
		createSQL:   "binding for (select * from t) union all (select * from t) using (select * from t use index(index_t)) union all (select * from t use index())",
		overlaySQL:  "",
		querySQL:    "(select * from t) union all         (select * from t)",
		originSQL:   "( select * from `test` . `t` ) union all ( select * from `test` . `t` )",
		bindSQL:     "(SELECT * FROM `test`.`t` USE INDEX (`index_t`)) UNION ALL (SELECT * FROM `test`.`t` USE INDEX ())",
		dropSQL:     "binding for (select * from t) union all (select * from t)",
		memoryUsage: float64(249),
	},
	{
		createSQL:   "binding for select * from t intersect select * from t using select * from t use index(index_t) intersect select * from t use index()",
		overlaySQL:  "",
		querySQL:    "select * from t intersect         select * from t",
		originSQL:   "select * from `test` . `t` intersect select * from `test` . `t`",
		bindSQL:     "SELECT * FROM `test`.`t` USE INDEX (`index_t`) INTERSECT SELECT * FROM `test`.`t` USE INDEX ()",
		dropSQL:     "binding for select * from t intersect select * from t",
		memoryUsage: float64(237),
	},
	{
		createSQL:   "binding for select * from t except select * from t using select * from t use index(index_t) except select * from t use index()",
		overlaySQL:  "",
		querySQL:    "select * from t except         select * from t",
		originSQL:   "select * from `test` . `t` except select * from `test` . `t`",
		bindSQL:     "SELECT * FROM `test`.`t` USE INDEX (`index_t`) EXCEPT SELECT * FROM `test`.`t` USE INDEX ()",
		dropSQL:     "binding for select * from t except select * from t",
		memoryUsage: float64(231),
	},
	{
		createSQL:   "binding for select * from t using select /*+ use_index(t,index_t)*/ * from t",
		overlaySQL:  "",
		querySQL:    "select * from t ",
		originSQL:   "select * from `test` . `t`",
		bindSQL:     "SELECT /*+ use_index(`t` `index_t`)*/ * FROM `test`.`t`",
		dropSQL:     "binding for select * from t",
		memoryUsage: float64(166),
	},
	{
		createSQL:   "binding for delete from t where i = 1 using delete /*+ use_index(t,index_t) */ from t where i = 1",
		overlaySQL:  "",
		querySQL:    "delete    from t where   i = 2",
		originSQL:   "delete from `test` . `t` where `i` = ?",
		bindSQL:     "DELETE /*+ use_index(`t` `index_t`)*/ FROM `test`.`t` WHERE `i` = 1",
		dropSQL:     "binding for delete from t where i = 1",
		memoryUsage: float64(190),
	},
	{
		createSQL:   "binding for delete t, t1 from t inner join t1 on t.s = t1.s where t.i = 1 using delete /*+ use_index(t,index_t), hash_join(t,t1) */ t, t1 from t inner join t1 on t.s = t1.s where t.i = 1",
		overlaySQL:  "",
		querySQL:    "delete t,   t1 from t inner join t1 on t.s = t1.s  where   t.i = 2",
		originSQL:   "delete `test` . `t` , `test` . `t1` from `test` . `t` join `test` . `t1` on `t` . `s` = `t1` . `s` where `t` . `i` = ?",
		bindSQL:     "DELETE /*+ use_index(`t` `index_t`) hash_join(`t`, `t1`)*/ `test`.`t`,`test`.`t1` FROM `test`.`t` JOIN `test`.`t1` ON `t`.`s` = `t1`.`s` WHERE `t`.`i` = 1",
		dropSQL:     "binding for delete t, t1 from t inner join t1 on t.s = t1.s where t.i = 1",
		memoryUsage: float64(402),
	},
	{
		createSQL:   "binding for update t set s = 'a' where i = 1 using update /*+ use_index(t,index_t) */ t set s = 'a' where i = 1",
		overlaySQL:  "",
		querySQL:    "update   t  set s='b' where i=2",
		originSQL:   "update `test` . `t` set `s` = ? where `i` = ?",
		bindSQL:     "UPDATE /*+ use_index(`t` `index_t`)*/ `test`.`t` SET `s`='a' WHERE `i` = 1",
		dropSQL:     "binding for update t set s = 'a' where i = 1",
		memoryUsage: float64(204),
	},
	{
		createSQL:   "binding for update t, t1 set t.s = 'a' where t.i = t1.i using update /*+ inl_join(t1) */ t, t1 set t.s = 'a' where t.i = t1.i",
		overlaySQL:  "",
		querySQL:    "update   t  , t1 set t.s='b' where t.i=t1.i",
		originSQL:   "update ( `test` . `t` ) join `test` . `t1` set `t` . `s` = ? where `t` . `i` = `t1` . `i`",
		bindSQL:     "UPDATE /*+ inl_join(`t1`)*/ (`test`.`t`) JOIN `test`.`t1` SET `t`.`s`='a' WHERE `t`.`i` = `t1`.`i`",
		dropSQL:     "binding for update t, t1 set t.s = 'a' where t.i = t1.i",
		memoryUsage: float64(262),
	},
	{
		createSQL:   "binding for insert into t1 select * from t where t.i = 1 using insert into t1 select /*+ use_index(t,index_t) */ * from t where t.i = 1",
		overlaySQL:  "",
		querySQL:    "insert  into   t1 select * from t where t.i  = 2",
		originSQL:   "insert into `test` . `t1` select * from `test` . `t` where `t` . `i` = ?",
		bindSQL:     "INSERT INTO `test`.`t1` SELECT /*+ use_index(`t` `index_t`)*/ * FROM `test`.`t` WHERE `t`.`i` = 1",
		dropSQL:     "binding for insert into t1 select * from t where t.i = 1",
		memoryUsage: float64(254),
	},
	{
		createSQL:   "binding for replace into t1 select * from t where t.i = 1 using replace into t1 select /*+ use_index(t,index_t) */ * from t where t.i = 1",
		overlaySQL:  "",
		querySQL:    "replace  into   t1 select * from t where t.i  = 2",
		originSQL:   "replace into `test` . `t1` select * from `test` . `t` where `t` . `i` = ?",
		bindSQL:     "REPLACE INTO `test`.`t1` SELECT /*+ use_index(`t` `index_t`)*/ * FROM `test`.`t` WHERE `t`.`i` = 1",
		dropSQL:     "binding for replace into t1 select * from t where t.i = 1",
		memoryUsage: float64(256),
	},
}

func TestLoadBindingTimeLag(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec(`create table t (a int)`)
	tk.MustExec(`create global binding using select * from t`)
	numBindings := len(tk.MustQuery(`show global bindings`).Rows())
	require.Equal(t, 1, numBindings)

	tk.Session().SetValue(bindinfo.TestTimeLagInLoadingBinding, 5*time.Second)
	tk.MustExec(`create global binding using select * from t where a < 1`)
	numBindings = len(tk.MustQuery(`show global bindings`).Rows())
	require.Equal(t, 2, numBindings)

	tk.Session().SetValue(bindinfo.TestTimeLagInLoadingBinding, 15*time.Second)
	tk.MustExec(`create global binding using select * from t where a > 1`)
	numBindings = len(tk.MustQuery(`show global bindings`).Rows())
	require.Equal(t, 2, numBindings) // can't see the latest one since the time lag tolerance is only 10s
}

func TestGlobalBinding(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)

	for _, testSQL := range testSQLs {
		utilCleanBindingEnv(tk)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("drop table if exists t1")
		tk.MustExec("create table t(i int, s varchar(20))")
		tk.MustExec("create table t1(i int, s varchar(20))")
		tk.MustExec("create index index_t on t(i,s)")

		_, err := tk.Exec("create global " + testSQL.createSQL)
		require.NoErrorf(t, err, "testSQL: %+v", testSQL)

		if testSQL.overlaySQL != "" {
			_, err = tk.Exec("create global " + testSQL.overlaySQL)
			require.NoErrorf(t, err, "testSQL: %+v", testSQL)
		}

		stmt, _, _ := utilNormalizeWithDefaultDB(t, testSQL.querySQL)

		_, noDBDigest := bindinfo.NormalizeStmtForBinding(stmt, "", true)
		binding, matched := dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
		require.Truef(t, matched, "testSQL %+v", testSQL)
		require.Equalf(t, testSQL.originSQL, binding.OriginalSQL, "testSQL %+v", testSQL)
		require.Equalf(t, testSQL.bindSQL, binding.BindSQL, "testSQL %+v", testSQL)
		require.Equalf(t, "test", binding.Db, "testSQL %+v", testSQL)
		require.Equalf(t, bindinfo.StatusEnabled, binding.Status, "testSQL %+v", testSQL)
		require.NotNilf(t, binding.Charset, "testSQL %+v", testSQL)
		require.NotNilf(t, binding.Collation, "testSQL %+v", testSQL)
		require.NotNilf(t, binding.CreateTime, "testSQL %+v", testSQL)
		require.NotNilf(t, binding.UpdateTime, "testSQL %+v", testSQL)

		rs, err := tk.Exec("show global bindings")
		require.NoErrorf(t, err, "testSQL %+v", testSQL)
		chk := rs.NewChunk(nil)
		err = rs.Next(context.TODO(), chk)
		require.NoErrorf(t, err, "testSQL %+v", testSQL)
		require.Equalf(t, 1, chk.NumRows(), "testSQL %+v", testSQL)
		row := chk.GetRow(0)
		require.Equalf(t, testSQL.originSQL, row.GetString(0), "testSQL %+v", testSQL)
		require.Equalf(t, testSQL.bindSQL, row.GetString(1), "testSQL %+v", testSQL)
		require.Equalf(t, "test", row.GetString(2), "testSQL %+v", testSQL)
		require.Equalf(t, bindinfo.StatusEnabled, row.GetString(3), "testSQL %+v", testSQL)
		require.NotNilf(t, row.GetTime(4), "testSQL %+v", testSQL)
		require.NotNilf(t, row.GetTime(5), "testSQL %+v", testSQL)
		require.NotNilf(t, row.GetString(6), "testSQL %+v", testSQL)
		require.NotNilf(t, row.GetString(7), "testSQL %+v", testSQL)

		bindHandle := bindinfo.NewBindingHandle(&mockSessionPool{tk.Session()})
		err = bindHandle.LoadFromStorageToCache(true, false)
		require.NoErrorf(t, err, "testSQL %+v", testSQL)
		require.Equalf(t, 1, len(bindHandle.GetAllBindings()), "testSQL %+v", testSQL)

		_, noDBDigest = bindinfo.NormalizeStmtForBinding(stmt, "", true)
		binding, matched = dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
		require.Truef(t, matched, "testSQL %+v", testSQL)
		require.Equalf(t, testSQL.originSQL, binding.OriginalSQL, "testSQL %+v", testSQL)
		require.Equalf(t, testSQL.bindSQL, binding.BindSQL, "testSQL %+v", testSQL)
		require.Equalf(t, "test", binding.Db, "testSQL %+v", testSQL)
		require.Equalf(t, bindinfo.StatusEnabled, binding.Status, "testSQL %+v", testSQL)
		require.NotNilf(t, binding.Charset, "testSQL %+v", testSQL)
		require.NotNilf(t, binding.Collation, "testSQL %+v", testSQL)
		require.NotNilf(t, binding.CreateTime, "testSQL %+v", testSQL)
		require.NotNilf(t, binding.UpdateTime, "testSQL %+v", testSQL)

		_, err = tk.Exec("drop global " + testSQL.dropSQL)
		require.Equalf(t, uint64(1), tk.Session().AffectedRows(), "testSQL %+v", testSQL)
		require.NoErrorf(t, err, "testSQL %+v", testSQL)
		_, noDBDigest = bindinfo.NormalizeStmtForBinding(stmt, "", true)
		_, matched = dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
		require.Falsef(t, matched, "testSQL %+v", testSQL) // dropped
		bindHandle = bindinfo.NewBindingHandle(&mockSessionPool{tk.Session()})
		err = bindHandle.LoadFromStorageToCache(true, false)
		require.NoErrorf(t, err, "testSQL %+v", testSQL)
		require.Equalf(t, 0, len(bindHandle.GetAllBindings()), "testSQL %+v", testSQL)

		_, noDBDigest = bindinfo.NormalizeStmtForBinding(stmt, "", true)
		_, matched = dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
		require.Falsef(t, matched, "testSQL %+v", testSQL) // dropped

		rs, err = tk.Exec("show global bindings")
		require.NoErrorf(t, err, "testSQL %+v", testSQL)
		chk = rs.NewChunk(nil)
		err = rs.Next(context.TODO(), chk)
		require.NoErrorf(t, err, "testSQL %+v", testSQL)
		require.Equalf(t, 0, chk.NumRows(), "testSQL %+v", testSQL)

		_, err = tk.Exec("delete from mysql.bind_info where source != 'builtin'")
		require.NoErrorf(t, err, "testSQL %+v", testSQL)
	}
}

func TestOutdatedInfoSchema(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, index idx(a))")
	tk.MustExec("create global binding for select * from t using select * from t use index(idx)")
	require.Nil(t, dom.BindingHandle().LoadFromStorageToCache(false, false))
	utilCleanBindingEnv(tk)
	tk.MustExec("create global binding for select * from t using select * from t use index(idx)")
}

func TestReloadBindings(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, index idx(a))")
	tk.MustExec("create global binding for select * from t using select * from t use index(idx)")
	rows := tk.MustQuery("show global bindings").Rows()
	require.Equal(t, 1, len(rows))
	rows = tk.MustQuery("select * from mysql.bind_info where source != 'builtin'").Rows()
	require.Equal(t, 1, len(rows))
	tk.MustExec(`drop global binding for select * from t`)
	rows = tk.MustQuery("show global bindings").Rows()
	require.Equal(t, 0, len(rows))
}

func TestSetVarFixControlWithBinding(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec(`create table t(id int, a varchar(100), b int, c int, index idx_ab(a, b))`)
	tk.MustQuery(`explain format='brief' select * from t where c = 10 and (a = 'xx' or (a = 'kk' and b = 1))`).Check(
		testkit.Rows(
			`IndexLookUp 1.00 root  `,
			`├─IndexRangeScan(Build) 10.10 cop[tikv] table:t, index:idx_ab(a, b) range:["kk" 1,"kk" 1], ["xx","xx"], keep order:false, stats:pseudo`,
			`└─Selection(Probe) 1.00 cop[tikv]  eq(test.t.c, 10)`,
			`  └─TableRowIDScan 10.10 cop[tikv] table:t keep order:false, stats:pseudo`))

	tk.MustExec(`create global binding using select /*+ set_var(tidb_opt_fix_control='44389:ON') */ * from t where c = 10 and (a = 'xx' or (a = 'kk' and b = 1))`)
	tk.MustQuery(`show warnings`).Check(testkit.Rows()) // no warning

	// the fix control can take effect
	tk.MustQuery(`explain format='brief' select * from t where c = 10 and (a = 'xx' or (a = 'kk' and b = 1))`).Check(
		testkit.Rows(`IndexLookUp 1.00 root  `,
			`├─IndexRangeScan(Build) 10.10 cop[tikv] table:t, index:idx_ab(a, b) range:["kk" 1,"kk" 1], ["xx","xx"], keep order:false, stats:pseudo`,
			`└─Selection(Probe) 1.00 cop[tikv]  eq(test.t.c, 10)`,
			`  └─TableRowIDScan 10.10 cop[tikv] table:t keep order:false, stats:pseudo`))
	tk.MustQuery(`select @@last_plan_from_binding`).Check(testkit.Rows("1"))
}

func TestRemoveDuplicatedPseudoBinding(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	checkPseudoBinding := func(num int) {
		tk.MustQuery(fmt.Sprintf("select count(1) from mysql.bind_info where original_sql='%s'",
			bindinfo.BuiltinPseudoSQL4BindLock)).Check(testkit.Rows(fmt.Sprintf("%d", num)))
	}
	insertPseudoBinding := func() {
		tk.MustExec(fmt.Sprintf(`INSERT INTO mysql.bind_info(original_sql, bind_sql, default_db, status, create_time, update_time, charset, collation, source)
            VALUES ('%v', '%v', "mysql", '%v', "2000-01-01 00:00:00", "2000-01-01 00:00:00", "", "", '%v')`,
			bindinfo.BuiltinPseudoSQL4BindLock, bindinfo.BuiltinPseudoSQL4BindLock, bindinfo.StatusBuiltin, bindinfo.StatusBuiltin))
	}
	removeDuplicated := func() {
		tk.MustExec(bindinfo.StmtRemoveDuplicatedPseudoBinding)
	}

	checkPseudoBinding(1)
	insertPseudoBinding()
	checkPseudoBinding(2)
	removeDuplicated()
	checkPseudoBinding(1)

	insertPseudoBinding()
	insertPseudoBinding()
	insertPseudoBinding()
	checkPseudoBinding(4)
	removeDuplicated()
	checkPseudoBinding(1)
	removeDuplicated()
	checkPseudoBinding(1)
}

type mockSessionPool struct {
	se sessionapi.Session
}

func (p *mockSessionPool) Get() (pools.Resource, error) {
	return p.se, nil
}

func (p *mockSessionPool) Put(pools.Resource) {}

func (p *mockSessionPool) Destroy(pools.Resource) {}

func (p *mockSessionPool) Close() {}

func TestShowBindingDigestField(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1(id int, key(id))")
	tk.MustExec("create table t2(id int, key(id))")
	tk.MustExec("create binding for select * from t1, t2 where t1.id = t2.id using select /*+ merge_join(t1, t2)*/ * from t1, t2 where t1.id = t2.id")
	result := tk.MustQuery("show bindings;")
	rows := result.Rows()[0]
	require.Equal(t, len(rows), 11)
	require.Equal(t, rows[9], "ac1ceb4eb5c01f7c03e29b7d0d6ab567e563f4c93164184cde218f20d07fd77c")
	tk.MustExec("drop binding for select * from t1, t2 where t1.id = t2.id")
	result = tk.MustQuery("show bindings;")
	require.Equal(t, len(result.Rows()), 0)

	tk.MustExec("create global binding for select * from t1, t2 where t1.id = t2.id using select /*+ merge_join(t1, t2)*/ * from t1, t2 where t1.id = t2.id")
	result = tk.MustQuery("show global bindings;")
	rows = result.Rows()[0]
	require.Equal(t, len(rows), 11)
	require.Equal(t, rows[9], "ac1ceb4eb5c01f7c03e29b7d0d6ab567e563f4c93164184cde218f20d07fd77c")
	tk.MustExec("drop global binding for select * from t1, t2 where t1.id = t2.id")
	result = tk.MustQuery("show global bindings;")
	require.Equal(t, len(result.Rows()), 0)
}

func TestIssue63032(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int, index idx_a(a))")

	// Enable pessimistic-auto-commit globally.
	origVal := config.GetGlobalConfig().PessimisticTxn.PessimisticAutoCommit.Load()
	config.GetGlobalConfig().PessimisticTxn.PessimisticAutoCommit.Store(true)
	defer config.GetGlobalConfig().PessimisticTxn.PessimisticAutoCommit.Store(origVal)

	// Ensure the session is in auto-commit mode (default) and pessimistic txn mode (default).
	tk.MustQuery("select @@autocommit").Check(testkit.Rows("1"))
	tk.MustQuery("select @@tidb_txn_mode").Check(testkit.Rows("pessimistic"))

	// CREATE BINDING should not panic with "context provider not set".
	tk.MustExec("create global binding for select * from t where a > 10 using select /*+ use_index(t, idx_a) */ * from t where a > 10")
	rows := tk.MustQuery("show global bindings").Rows()
	require.Len(t, rows, 1)
	require.Equal(t, bindinfo.StatusEnabled, rows[0][3])

	// Also test session binding.
	tk.MustExec("create binding for select * from t where a > 10 using select /*+ use_index(t, idx_a) */ * from t where a > 10")

	// DROP BINDING should also work.
	tk.MustExec("drop global binding for select * from t where a > 10")
	rows = tk.MustQuery("show global bindings").Rows()
	require.Len(t, rows, 0)
}

func TestIssue64558(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec(`create table t (a int)`)
	tk.MustExec(`create global binding using select * from t`)
	sqlDigest := tk.MustQuery(`show global bindings`).Rows()[0][9].(string)
	tk.MustExec(fmt.Sprintf(`set binding disabled for sql digest '%s'`, sqlDigest))
	tk.MustQuery(`show warnings`).Check(testkit.Rows()) // no warning
}

func TestOptimizeOnlyOnce(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, index idxa(a))")
	tk.MustExec("create global binding for select * from t using select * from t use index(idxa)")
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/planner/checkOptimizeCountOne", "return(\"select * from t\")"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/planner/checkOptimizeCountOne"))
	}()
	tk.MustQuery("select * from t").Check(testkit.Rows())
}

func TestNormalizeStmtForBinding(t *testing.T) {
	tests := []struct {
		sql        string
		normalized string
		digest     string
	}{
		{"select 1 from b where (x,y) in ((1, 3), ('3', 1))", "select ? from `b` where row ( `x` , `y` ) in ( ... )", "ab6c607d118c24030807f8d1c7c846ec23e3b752fd88ed763bb8e26fbfa56a83"},
		{"select 1 from b where (x,y) in ((1, 3), ('3', 1), (2, 3))", "select ? from `b` where row ( `x` , `y` ) in ( ... )", "ab6c607d118c24030807f8d1c7c846ec23e3b752fd88ed763bb8e26fbfa56a83"},
		{"select 1 from b where (x,y) in ((1, 3), ('3', 1), (2, 3),('x', 'y'))", "select ? from `b` where row ( `x` , `y` ) in ( ... )", "ab6c607d118c24030807f8d1c7c846ec23e3b752fd88ed763bb8e26fbfa56a83"},
		{"select 1 from b where (x,y) in ((1, 3), ('3', 1), (2, 3),('x', 'y'),('x', 'y'))", "select ? from `b` where row ( `x` , `y` ) in ( ... )", "ab6c607d118c24030807f8d1c7c846ec23e3b752fd88ed763bb8e26fbfa56a83"},
		{"select 1 from b where (x) in ((1), ('3'), (2),('x'),('x'))", "select ? from `b` where `x` in ( ... )", "695a1f42dbae3cae4a5d475d7a9d67955aed6d9790c1ffa20106d80f79b33dc0"},
		{"select 1 from b where (x) in ((1), ('3'), (2),('x'))", "select ? from `b` where `x` in ( ... )", "695a1f42dbae3cae4a5d475d7a9d67955aed6d9790c1ffa20106d80f79b33dc0"},
	}
	for _, test := range tests {
		stmt, _, _ := utilNormalizeWithDefaultDB(t, test.sql)
		n, digest := bindinfo.NormalizeStmtForBinding(stmt, "", true)
		require.Equalf(t, test.normalized, n, "sql: %s", test.sql)
		require.Equalf(t, test.digest, digest, "sql: %s", test.sql)
	}

	parenthesesTests := []struct {
		sql        string
		normalized string
	}{
		// The inner addition is redundant inside a function argument and can be
		// restored without changing the expression boundary.
		{
			"select 1 from b where abs((x + 1)) = 2",
			"select ? from `b` where `abs` ( `x` + ? ) = ?",
		},
		// Addition has lower precedence than multiplication, so the left child
		// parentheses are semantic.
		{
			"select 1 from b where (x + 1) * y = 2",
			"select ? from `b` where ( `x` + ? ) * `y` = ?",
		},
		// The same precedence rule applies to the right child of multiplication.
		{
			"select 1 from b where x * (y + z) = 2",
			"select ? from `b` where `x` * ( `y` + `z` ) = ?",
		},
		// OR has lower precedence than AND and must stay grouped as the right child.
		{
			"select 1 from b where x = 1 and (y = 1 or y = 2)",
			"select ? from `b` where `x` = ? and ( `y` = ? or `y` = ? )",
		},
		// IN, LIKE, REGEXP, IS NULL, IS TRUE, BETWEEN, subquery comparison,
		// MEMBER OF, BINARY, and COLLATE are not BinaryOperationExpr parents,
		// but their operands still need precedence context so a lower-precedence
		// OR group keeps its parentheses.
		{
			"select 1 from b where (x or y) in (1, 2)",
			"select ? from `b` where ( `x` or `y` ) in ( ... )",
		},
		{
			"select 1 from b where (x or y) like 'x%'",
			"select ? from `b` where ( `x` or `y` ) like ?",
		},
		{
			"select 1 from b where (x or y) regexp 'x'",
			"select ? from `b` where ( `x` or `y` ) regexp ?",
		},
		{
			"select 1 from b where (x or y) is null",
			"select ? from `b` where ( `x` or `y` ) is ?",
		},
		{
			"select 1 from b where (x or y) is true",
			"select ? from `b` where ( `x` or `y` ) is true",
		},
		{
			"select 1 from b where (x or y) between 1 and 2",
			"select ? from `b` where ( `x` or `y` ) between ? and ?",
		},
		{
			"select 1 from b where x between (y or z) and 1",
			"select ? from `b` where `x` between ( `y` or `z` ) and ?",
		},
		// Operator-like expressions that are not BinaryOperationExpr still need
		// to keep their outer parentheses under a tighter arithmetic parent.
		// Otherwise `(x LIKE 'a') + 1` would be restored as `x LIKE 'a' + 1`,
		// which MySQL parses as `x LIKE ('a' + 1)`.
		{
			"select 1 from b where (x like 'test') + 1",
			"select ? from `b` where ( `x` like ? ) + ?",
		},
		{
			"select 1 from b where x like ('test' or 'fallback')",
			"select ? from `b` where `x` like ( ? or ? )",
		},
		{
			"select 1 from b where (x regexp 'x') + 1",
			"select ? from `b` where ( `x` regexp ? ) + ?",
		},
		{
			"select 1 from b where (x in (1, 2)) + 1",
			"select ? from `b` where ( `x` in ( ... ) ) + ?",
		},
		{
			"select 1 from b where (x is null) + 1",
			"select ? from `b` where ( `x` is ? ) + ?",
		},
		{
			"select 1 from b where (x is true) + 1",
			"select ? from `b` where ( `x` is true ) + ?",
		},
		{
			"select 1 from b where (x between y and z) + 1",
			"select ? from `b` where ( `x` between `y` and `z` ) + ?",
		},
		{
			"select 1 from b where (x or y) = any (select z from b)",
			"select ? from `b` where ( `x` or `y` ) = any ( select `z` from `b` )",
		},
		{
			"select 1 from b where (x = any (select z from b)) + 1",
			"select ? from `b` where ( `x` = any ( select `z` from `b` ) ) + ?",
		},
		{
			"select 1 from b where exists (select 1 from b where (x or y) in (1, 2))",
			"select ? from `b` where exists ( select ? from `b` where ( `x` or `y` ) in ( ... ) )",
		},
		{
			"select 1 from b where (x or y) member of ('[true]')",
			"select ? from `b` where ( `x` or `y` ) member of ( ? )",
		},
		{
			"select 1 from b where 1 member of ((x or y))",
			"select ? from `b` where ? member of ( ( `x` or `y` ) )",
		},
		{
			"select 1 from b where (1 member of ('[true]')) + 1",
			"select ? from `b` where ( ? member of ( ? ) ) + ?",
		},
		{
			"select 1 from b where binary (x or y)",
			"select ? from `b` where binary ( `x` or `y` )",
		},
		{
			"select 1 from b where (x or y) collate utf8mb4_bin",
			"select ? from `b` where ( `x` or `y` ) collate `utf8mb4_bin`",
		},
		// Unary NOT keeps its operand parenthesized so the restore output does not
		// expose a different parse boundary.
		{
			"select 1 from b where not (x = 1)",
			"select ? from `b` where not ( `x` = ? )",
		},
		{
			"select 1 from b where (not x) = 1",
			"select ? from `b` where ( not `x` ) = ?",
		},
		// Bitwise XOR binds tighter than addition, so `(x + y) ^ z` must preserve
		// the addition group.
		{
			"select 1 from b where (x + y) ^ z = 1",
			"select ? from `b` where ( `x` + `y` ) ^ `z` = ?",
		},
		// Bitwise XOR also binds tighter than multiplication in MySQL.
		{
			"select 1 from b where (x * y) ^ z = 1",
			"select ? from `b` where ( `x` * `y` ) ^ `z` = ?",
		},
		// The XOR child binds tighter than addition, so the right-child
		// parentheses are redundant here.
		{
			"select 1 from b where x + (y ^ z) = 1",
			"select ? from `b` where `x` + `y` ^ `z` = ?",
		},
		// BETWEEN binds weaker than comparison operators, so the parentheses
		// around BETWEEN are semantic in this shape.
		{
			"select 1 from b where (x between y and z) = 1",
			"select ? from `b` where ( `x` between `y` and `z` ) = ?",
		},
		// Arithmetic operators are not safe to reassociate in binding
		// normalization because finite-precision SQL evaluation can differ by
		// grouping, for example with floating-point values.
		{
			"select 1 from b where x + (y + z) = 1",
			"select ? from `b` where `x` + ( `y` + `z` ) = ?",
		},
		{
			"select 1 from b where x * (y * z) = 1",
			"select ? from `b` where `x` * ( `y` * `z` ) = ?",
		},
		// The outer parentheses are required because subtraction binds weaker
		// than multiplication. The left addition can be restored without its own
		// parentheses because the surrounding subtraction is left-associative,
		// while the right addition must keep its grouping.
		{
			"select 1 from b where x * ((y + z) - (u + v)) = 1",
			"select ? from `b` where `x` * ( `y` + `z` - ( `u` + `v` ) ) = ?",
		},
		// Function-call arguments can drop the redundant outer parentheses, but
		// the right side of subtraction must still keep its addition group.
		{
			"select 1 from b where abs(((y + z) - (u + v))) = 1",
			"select ? from `b` where `abs` ( `y` + `z` - ( `u` + `v` ) ) = ?",
		},
	}
	for _, test := range parenthesesTests {
		stmt, _, _ := utilNormalizeWithDefaultDB(t, test.sql)
		n, _ := bindinfo.NormalizeStmtForBinding(stmt, "", true)
		require.Equalf(t, test.normalized, n, "sql: %s", test.sql)
	}

	issue67363SQLs := []string{
		"select pid from t where id=1 and (ptype=1 or ptype=2) order by pid limit 10",
		"select pid from t where id=1 and ((ptype=1) or ptype=2) order by pid limit 10",
		"select pid from t where id=1 and (ptype=1 or (ptype=2)) order by pid limit 10",
		"select pid from t where id=1 and ((ptype=1) or (ptype=2)) order by pid limit 10",
		"select pid from t where (id=1) and (ptype=1 or ptype=2) order by pid limit 10",
		"select pid from t where (id=1) and ((ptype=1) or ptype=2) order by pid limit 10",
		"select pid from t where (id=1) and (ptype=1 or (ptype=2)) order by pid limit 10",
		"select pid from t where (id=1) and ((ptype=1) or (ptype=2)) order by pid limit 10",
		"select pid from t where (id=1 and (ptype=1 or ptype=2)) order by pid limit 10",
		"select pid from t where (id=1 and ((ptype=1) or ptype=2)) order by pid limit 10",
		"select pid from t where (id=1 and (ptype=1 or (ptype=2))) order by pid limit 10",
		"select pid from t where (id=1 and ((ptype=1) or (ptype=2))) order by pid limit 10",
		"select pid from t where ((id=1) and (ptype=1 or ptype=2)) order by pid limit 10",
		"select pid from t where ((id=1) and ((ptype=1) or ptype=2)) order by pid limit 10",
		"select pid from t where ((id=1) and (ptype=1 or (ptype=2))) order by pid limit 10",
		"select pid from t where ((id=1) and ((ptype=1) or (ptype=2))) order by pid limit 10",
	}
	var normalized, digest string
	for i, sql := range issue67363SQLs {
		stmt, _, _ := utilNormalizeWithDefaultDB(t, sql)
		n, d := bindinfo.NormalizeStmtForBinding(stmt, "", true)
		if i == 0 {
			normalized, digest = n, d
			continue
		}
		require.Equalf(t, normalized, n, "sql: %s", sql)
		require.Equalf(t, digest, d, "sql: %s", sql)
	}
}

func BenchmarkNormalizeStmtForBinding(b *testing.B) {
	testParser := parser.New()
	benchmarks := []struct {
		name string
		sql  string
	}{
		{
			name: "simple",
			sql:  "select * from t where a = 1 and b = 1",
		},
		{
			name: "redundant_parentheses",
			sql:  "select * from t where ((a = 1) and ((b = 1) or (b = 2))) and abs((c + 1)) = 3",
		},
		{
			name: "precedence_sensitive",
			sql:  "select * from t where ((a + b) * c = 1) and ((a between b and c) = 1) and ((x * y) ^ z = 1)",
		},
	}

	for _, bm := range benchmarks {
		stmt, err := testParser.ParseOneStmt(bm.sql, "", "")
		require.NoError(b, err)
		b.Run(bm.name, func(b *testing.B) {
			b.ReportAllocs()
			var normalized string
			for b.Loop() {
				normalized, _ = bindinfo.NormalizeStmtForBinding(stmt, "test", true)
			}
			runtime.KeepAlive(normalized)
		})
	}
}

func TestHintsSetID(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, index idx_a(a))")
	tk.MustExec("create global binding for select * from t where a > 10 using select /*+ use_index(test.t, idx_a) */ * from t where a > 10")
	// Verify the added Binding contains ID with restored query block.
	stmt, err := parser.New().ParseOneStmt("select * from t where a > ?", "", "")
	require.NoError(t, err)
	_, noDBDigest := bindinfo.NormalizeStmtForBinding(stmt, "", true)
	binding, matched := dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
	require.True(t, matched)
	require.Equal(t, "select * from `test` . `t` where `a` > ?", binding.OriginalSQL)
	require.Equal(t, "use_index(@`sel_1` `test`.`t` `idx_a`)", binding.ID)

	utilCleanBindingEnv(tk)
	tk.MustExec("create global binding for select * from t where a > 10 using select /*+ use_index(t, idx_a) */ * from t where a > 10")
	_, noDBDigest = bindinfo.NormalizeStmtForBinding(stmt, "", true)
	binding, matched = dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
	require.True(t, matched)
	require.Equal(t, "select * from `test` . `t` where `a` > ?", binding.OriginalSQL)
	require.Equal(t, "use_index(@`sel_1` `test`.`t` `idx_a`)", binding.ID)

	utilCleanBindingEnv(tk)
	tk.MustExec("create global binding for select * from t where a > 10 using select /*+ use_index(@sel_1 t, idx_a) */ * from t where a > 10")
	_, noDBDigest = bindinfo.NormalizeStmtForBinding(stmt, "", true)
	binding, matched = dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
	require.True(t, matched)
	require.Equal(t, "select * from `test` . `t` where `a` > ?", binding.OriginalSQL)
	require.Equal(t, "use_index(@`sel_1` `test`.`t` `idx_a`)", binding.ID)

	utilCleanBindingEnv(tk)
	tk.MustExec("create global binding for select * from t where a > 10 using select /*+ use_index(@qb1 t, idx_a) qb_name(qb1) */ * from t where a > 10")
	_, noDBDigest = bindinfo.NormalizeStmtForBinding(stmt, "", true)
	binding, matched = dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
	require.True(t, matched)
	require.Equal(t, "select * from `test` . `t` where `a` > ?", binding.OriginalSQL)
	require.Equal(t, "use_index(@`sel_1` `test`.`t` `idx_a`)", binding.ID)

	utilCleanBindingEnv(tk)
	tk.MustExec("create global binding for select * from t where a > 10 using select /*+ use_index(T, IDX_A) */ * from t where a > 10")
	_, noDBDigest = bindinfo.NormalizeStmtForBinding(stmt, "", true)
	binding, matched = dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
	require.True(t, matched)
	require.Equal(t, "select * from `test` . `t` where `a` > ?", binding.OriginalSQL)
	require.Equal(t, "use_index(@`sel_1` `test`.`t` `idx_a`)", binding.ID)

	utilCleanBindingEnv(tk)
	err = tk.ExecToErr("create global binding for select * from t using select /*+ non_exist_hint() */ * from t")
	require.True(t, terror.ErrorEqual(err, parser.ErrParse))
	tk.MustExec("create global binding for select * from t where a > 10 using select * from t where a > 10")
	_, noDBDigest = bindinfo.NormalizeStmtForBinding(stmt, "", true)
	binding, matched = dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
	require.True(t, matched)
	require.Equal(t, "select * from `test` . `t` where `a` > ?", binding.OriginalSQL)
}

func TestErrorBind(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustContainErrMsg("create global binding for select * xxx", "You have an error in your SQL syntax")
	tk.MustExec("drop table if exists t")
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t(i int, s varchar(20))")
	tk.MustExec("create table t1(i int, s varchar(20))")
	tk.MustExec("create index index_t on t(i,s)")

	_, err := tk.Exec("create global binding for select * from t where i>100 using select * from t use index(index_t) where i>100")
	require.NoError(t, err, "err %v", err)

	stmt, err := parser.New().ParseOneStmt("select * from test . t where i > ?", "", "")
	require.NoError(t, err)
	_, noDBDigest := bindinfo.NormalizeStmtForBinding(stmt, "", true)
	binding, matched := dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
	require.True(t, matched)
	require.Equal(t, "select * from `test` . `t` where `i` > ?", binding.OriginalSQL)
	require.Equal(t, "SELECT * FROM `test`.`t` USE INDEX (`index_t`) WHERE `i` > 100", binding.BindSQL)
	require.Equal(t, "test", binding.Db)
	require.Equal(t, bindinfo.StatusEnabled, binding.Status)
	require.NotNil(t, binding.Charset)
	require.NotNil(t, binding.Collation)
	require.NotNil(t, binding.CreateTime)
	require.NotNil(t, binding.UpdateTime)

	tk.MustExec("drop index index_t on t")
	require.Equal(t, 1, len(tk.MustQuery(`show global bindings`).Rows()))
	tk.MustQuery("select * from t where i > 10")
}

func TestBestPlanInBaselines(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, INDEX ia (a), INDEX ib (b));")
	tk.MustExec("insert into t value(1, 1);")

	// before binding
	tk.MustQuery("select a, b from t where a = 3 limit 1, 100")
	require.Equal(t, "t:ia", tk.Session().GetSessionVars().StmtCtx.IndexNames[0])
	tk.MustUseIndex("select a, b from t where a = 3 limit 1, 100", "ia(a)")

	tk.MustQuery("select a, b from t where b = 3 limit 1, 100")
	require.Equal(t, "t:ib", tk.Session().GetSessionVars().StmtCtx.IndexNames[0])
	tk.MustUseIndex("select a, b from t where b = 3 limit 1, 100", "ib(b)")

	tk.MustExec(`create global binding for select a, b from t where a = 1 limit 0, 1 using select /*+ use_index(@sel_1 test.t ia) */ a, b from t where a = 1 limit 0, 1`)
	tk.MustExec(`create global binding for select a, b from t where b = 1 limit 0, 1 using select /*+ use_index(@sel_1 test.t ib) */ a, b from t where b = 1 limit 0, 1`)

	stmt, _, _ := utilNormalizeWithDefaultDB(t, "select a, b from t where a = 1 limit 0, 1")

	_, noDBDigest := bindinfo.NormalizeStmtForBinding(stmt, "", true)
	binding, matched := dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
	require.True(t, matched)
	require.Equal(t, "select `a` , `b` from `test` . `t` where `a` = ? limit ...", binding.OriginalSQL)
	require.Equal(t, "SELECT /*+ use_index(@`sel_1` `test`.`t` `ia`)*/ `a`,`b` FROM `test`.`t` WHERE `a` = 1 LIMIT 0,1", binding.BindSQL)
	require.Equal(t, "test", binding.Db)
	require.Equal(t, bindinfo.StatusEnabled, binding.Status)

	tk.MustQuery("select a, b from t where a = 3 limit 1, 10")
	require.Equal(t, "t:ia", tk.Session().GetSessionVars().StmtCtx.IndexNames[0])
	tk.MustUseIndex("select a, b from t where a = 3 limit 1, 100", "ia(a)")

	tk.MustQuery("select a, b from t where b = 3 limit 1, 100")
	require.Equal(t, "t:ib", tk.Session().GetSessionVars().StmtCtx.IndexNames[0])
	tk.MustUseIndex("select a, b from t where b = 3 limit 1, 100", "ib(b)")
}

// TestBindingSymbolList tests sql with "?, ?, ?, ?", fixes #13871
func TestBindingSymbolList(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, INDEX ia (a), INDEX ib (b));")
	tk.MustExec("insert into t value(1, 1);")

	// before binding
	tk.MustQuery("select a, b from t where a = 3 limit 1, 100")
	require.Equal(t, "t:ia", tk.Session().GetSessionVars().StmtCtx.IndexNames[0])
	tk.MustUseIndex("select a, b from t where a = 3 limit 1, 100", "ia(a)")

	tk.MustExec(`create global binding for select a, b from t where a = 1 limit 0, 1 using select a, b from t use index (ib) where a = 1 limit 0, 1`)

	// after binding
	tk.MustQuery("select a, b from t where a = 3 limit 1, 100")
	require.Equal(t, "t:ib", tk.Session().GetSessionVars().StmtCtx.IndexNames[0])
	tk.MustUseIndex("select a, b from t where a = 3 limit 1, 100", "ib(b)")

	// Normalize
	stmt, err := parser.New().ParseOneStmt("select a, b from test . t where a = 1 limit 0, 1", "", "")
	require.NoError(t, err)

	_, noDBDigest := bindinfo.NormalizeStmtForBinding(stmt, "", true)
	binding, matched := dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
	require.True(t, matched)
	require.Equal(t, "select `a` , `b` from `test` . `t` where `a` = ? limit ...", binding.OriginalSQL)
	require.Equal(t, "SELECT `a`,`b` FROM `test`.`t` USE INDEX (`ib`) WHERE `a` = 1 LIMIT 0,1", binding.BindSQL)
	require.Equal(t, "test", binding.Db)
	require.Equal(t, bindinfo.StatusEnabled, binding.Status)
	require.NotNil(t, binding.Charset)
	require.NotNil(t, binding.Collation)
	require.NotNil(t, binding.CreateTime)
	require.NotNil(t, binding.UpdateTime)
}

func TestBindingQueryInList(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t (a int)`)

	inList := []string{"(1)", "(1, 2)", "(1, 2, 3)"}
	for _, bindingInList := range inList {
		tk.MustExec(`create global binding using select * from t where a in ` + bindingInList)
		require.NoErrorf(t, dom.BindingHandle().LoadFromStorageToCache(true, false), "bindingInList: %+v", bindingInList)
		require.Equalf(t, 1, len(tk.MustQuery(`show global bindings`).Rows()), "bindingInList: %+v", bindingInList)

		for _, queryInList := range inList {
			tk.MustQuery(`select * from t where a in ` + queryInList)
			tk.MustQuery(`select @@last_plan_from_binding`).Check(testkit.Rows("1"))
		}

		tk.MustExec(`drop global binding for select * from t where a in ` + bindingInList)
		require.NoErrorf(t, dom.BindingHandle().LoadFromStorageToCache(true, false), "bindingInList: %+v", bindingInList)
		require.Equalf(t, 0, len(tk.MustQuery(`show global bindings`).Rows()), "bindingInList: %+v", bindingInList)
	}
}

func TestIssue64070(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`set tidb_opt_enable_fuzzy_binding=true`)
	tk.MustExec(`create table tttt (a int)`)
	tk.MustExec(`create global binding using select * from test.tttt`)
	sqlDigest := tk.MustQuery(`select sql_digest from mysql.bind_info where bind_sql like "%tttt%"`).Rows()[0][0].(string)
	tk.MustExec(fmt.Sprintf(`SET BINDING DISABLED FOR SQL DIGEST '%v'`, sqlDigest)) // disable this binding
	tk.MustExec(`create global binding using select * from *.tttt`)
	tk.MustQuery(`select bind_sql, status from mysql.bind_info where source != "builtin" order by bind_sql`).Check(testkit.Rows(
		"SELECT * FROM `*`.`tttt` enabled", // enabled cross-db binding v.s. disabled normal binding
		"SELECT * FROM `test`.`tttt` disabled"))
	tk.MustQuery(`select * from tttt`)
	tk.MustQuery(`select @@last_plan_from_binding`).Check(testkit.Rows("1")) // use the cross-db binding
}

// TestBindingInListWithSingleLiteral tests sql with "IN (Lit)", fixes #44298
func TestBindingInListWithSingleLiteral(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, INDEX ia (a), INDEX ib (b));")
	tk.MustExec("insert into t value(1, 1);")

	// GIVEN
	sqlcmd := "select a, b from t where a in (1)"
	bindingStmt := `create global binding for select a, b from t where a in (1, 2, 3) using select a, b from t use index (ib) where a in (1, 2, 3)`

	// before binding
	tk.MustQuery(sqlcmd)
	require.Equal(t, "t:ia", tk.Session().GetSessionVars().StmtCtx.IndexNames[0])
	tk.MustUseIndex(sqlcmd, "ia(a)")

	tk.MustExec(bindingStmt)

	// after binding
	tk.MustQuery(sqlcmd)
	require.Equal(t, "t:ib", tk.Session().GetSessionVars().StmtCtx.IndexNames[0])
	tk.MustUseIndex(sqlcmd, "ib(b)")

	tk.MustQuery("select @@last_plan_from_binding").Check(testkit.Rows("1"))

	// Normalize
	stmt, err := parser.New().ParseOneStmt("select a, b from test . t where a in (1)", "", "")
	require.NoError(t, err)

	_, noDBDigest := bindinfo.NormalizeStmtForBinding(stmt, "", true)
	binding, matched := dom.BindingHandle().MatchingBinding(tk.Session(), noDBDigest, bindinfo.CollectTableNames(stmt))
	require.True(t, matched)
	require.Equal(t, "select `a` , `b` from `test` . `t` where `a` in ( ... )", binding.OriginalSQL)
	require.Equal(t, "SELECT `a`,`b` FROM `test`.`t` USE INDEX (`ib`) WHERE `a` IN (1,2,3)", binding.BindSQL)
	require.Equal(t, "test", binding.Db)
	require.Equal(t, bindinfo.StatusEnabled, binding.Status)
	require.NotNil(t, binding.Charset)
	require.NotNil(t, binding.Collation)
	require.NotNil(t, binding.CreateTime)
	require.NotNil(t, binding.UpdateTime)
}

func utilCleanBindingEnv(tk *testkit.TestKit) {
	tk.MustExec("update mysql.bind_info set status='deleted' where source != 'builtin'")
	tk.MustExec(`admin reload bindings`)
	tk.MustExec("delete from mysql.bind_info where source != 'builtin'")
	tk.MustExec(`admin reload bindings`)
}

func utilNormalizeWithDefaultDB(t *testing.T, sql string) (stmt ast.StmtNode, normalized, digest string) {
	testParser := parser.New()
	stmt, err := testParser.ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	normalized, digestResult := parser.NormalizeDigestForBinding(bindinfo.RestoreDBForBinding(stmt, "test"))
	return stmt, normalized, digestResult.String()
}
