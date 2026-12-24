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

package executor_test

import (
	"compress/gzip"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/server"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testutil"
	"github.com/pingcap/tidb/pkg/util/logutil"
	semv1 "github.com/pingcap/tidb/pkg/util/sem"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func createRPCServer(t *testing.T, dom *domain.Domain) *grpc.Server {
	sm := &testkit.MockSessionManager{}
	sm.PS = append(sm.PS, &sessmgr.ProcessInfo{
		ID:      1,
		User:    "root",
		Host:    "127.0.0.1",
		Command: mysql.ComQuery,
	})
	return createRPCServerWithSessionManager(t, dom, sm)
}

func createRPCServerWithSessionManager(t *testing.T, dom *domain.Domain, sm sessmgr.Manager) *grpc.Server {
	t.Cleanup(config.RestoreFunc())

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	host, port, err := net.SplitHostPort(lis.Addr().String())
	require.NoError(t, err)
	portNum, err := strconv.Atoi(port)
	require.NoError(t, err)

	srv := server.NewRPCServer(config.GetGlobalConfig(), dom, sm)
	go func() {
		err = srv.Serve(lis)
		require.NoError(t, err)
	}()

	config.UpdateGlobal(func(conf *config.Config) {
		conf.Status.StatusPort = uint(portNum)
		conf.AdvertiseAddress = host
	})

	// Wait for server to be ready using require.Eventually
	addr := lis.Addr().String()
	require.Eventually(t, func() bool {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			conn.Close()
			return true
		}
		return false
	}, 10*time.Second, 100*time.Millisecond, "RPC server failed to start")
	return srv
}

// killRecorder records the connections that a KILL reached.
type killRecorder struct {
	testkit.MockSessionManager
	killed atomic.Uint64
}

func (r *killRecorder) Kill(connID uint64, _, _, _ bool) {
	r.killed.Store(connID)
}

func TestKillRemoteConnectionPrivilege(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	root := testkit.NewTestKit(t, store)
	root.MustExec("create user killer, victim, restricted")
	root.MustExec("create role kill_role")
	root.MustExec("grant connection_admin on *.* to kill_role")
	root.MustExec("grant restricted_user_admin on *.* to restricted")

	killerConn, victimConn, restrictedConn, newConn := dom.NextConnID(), dom.NextConnID(), dom.NextConnID(), dom.NextConnID()
	remote := &killRecorder{}
	remote.PS = []*sessmgr.ProcessInfo{
		{ID: killerConn, User: "killer", Host: "%"},
		{ID: victimConn, User: "victim", Host: "%"},
		{ID: restrictedConn, User: "restricted", Host: "%"},
	}
	// The connection newConn did not run a command.
	remote.Conn = map[uint64]sessionapi.Session{newConn: testkit.NewTestKit(t, store).Session()}
	srv := createRPCServerWithSessionManager(t, dom, remote)
	t.Cleanup(srv.Stop)

	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "killer", Hostname: "localhost"}, nil, nil, nil))
	// With a different server ID, the session sends the KILL to the RPC server.
	tk.Session().SetSessionManager(&testkit.MockSessionManager{SerID: dom.ServerID() + 1})
	requireKill := func(connID uint64, deniedPriv string) {
		t.Helper()
		remote.killed.Store(0)
		err := tk.ExecToErr(fmt.Sprintf("kill %d", connID))
		if deniedPriv == "" {
			require.NoError(t, err)
			require.Empty(t, tk.Session().GetSessionVars().StmtCtx.GetWarnings())
			require.Equal(t, connID, remote.killed.Load())
			return
		}
		require.EqualError(t, err, fmt.Sprintf("[planner:1227]Access denied; you need (at least one of) the %s privilege(s) for this operation", deniedPriv))
		require.Zero(t, remote.killed.Load())
	}

	requireKill(killerConn, "")
	requireKill(victimConn, "SUPER or CONNECTION_ADMIN")
	requireKill(newConn, "SUPER or CONNECTION_ADMIN")

	// The role is not a default role, so only the local TiDB knows that it is active.
	root.MustExec("grant kill_role to killer")
	requireKill(victimConn, "SUPER or CONNECTION_ADMIN")
	tk.MustExec("set role kill_role")
	requireKill(victimConn, "")
	tk.MustExec("set role none")

	root.MustExec("grant connection_admin on *.* to killer")
	requireKill(victimConn, "")
	requireKill(newConn, "")
	requireKill(restrictedConn, "")
	semv1.Enable()
	defer semv1.Disable()
	requireKill(victimConn, "")
	requireKill(restrictedConn, "RESTRICTED_CONNECTION_ADMIN")
	root.MustExec("grant restricted_connection_admin on *.* to killer")
	requireKill(restrictedConn, "")
}

func TestClusterTableSlowQueryInMemoryOriginalQuery(t *testing.T) {
	executor.StartSlowQueryCache()
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := createRPCServer(t, dom)
	t.Cleanup(srv.Stop)

	slowLogFile := filepath.Join(t.TempDir(), "tidb-slow.log")
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Log.SlowQueryFile = slowLogFile
	})
	require.NoError(t, logutil.InitLogger(config.GetGlobalConfig().Log.ToLogConfig()))
	tk := testkit.NewTestKit(t, store)
	originalMode := tk.MustQuery("select @@global.tidb_redact_log").Rows()[0][0].(string)
	originalThreshold := fmt.Sprint(tk.MustQuery("select @@tidb_slow_log_threshold").Rows()[0][0])
	t.Cleanup(func() {
		tk.MustExec("set tidb_slow_log_threshold = " + originalThreshold)
		tk.MustExec("set global tidb_redact_log = '" + originalMode + "'")
	})
	tk.MustExec("set tidb_slow_log_threshold = 0")
	tk.MustExec("set global tidb_redact_log = 'ON'")
	tk.MustExec("select 7123456789")

	// Establish that the SQL was cached locally before exercising the remote
	// session created by the cluster table's coprocessor request.
	tk.EventuallyMustQueryAndCheck(
		"select query, in_memory_original_query from information_schema.slow_query where query = 'select ?;'",
		nil, testkit.Rows("select ?; select 7123456789"), 3*time.Second, 20*time.Millisecond,
	)

	for _, mode := range []string{vardef.On, vardef.Off, vardef.Marker, vardef.On} {
		t.Run(mode, func(t *testing.T) {
			tk := testkit.NewTestKitWithSession(t, store, tk.Session())
			tk.MustExec("set global tidb_redact_log = '" + mode + "'")
			// Reading ignores tidb_redact_log, including a requesting session whose
			// value differs from the global mode and the coprocessor session.
			vars := tk.Session().GetSessionVars()
			vars.EnableRedactLog = vardef.Off
			if mode == vardef.Off {
				vars.EnableRedactLog = vardef.On
			}
			tk.MustQuery("select query, in_memory_original_query from information_schema.cluster_slow_query where query = 'select ?;'").
				Check(testkit.Rows("select ?; select 7123456789"))
		})
	}
}

func TestClusterTableSlowQuery(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := createRPCServer(t, dom)
	defer srv.Stop()

	logData0 := ""
	logData1 := `
# Time: 2020-02-15T18:00:01.000000+08:00
select 1;
# Time: 2020-02-15T19:00:05.000000+08:00
select 2;`
	logData2 := `
# Time: 2020-02-16T18:00:01.000000+08:00
select 3;
# Time: 2020-02-16T18:00:05.000000+08:00
select 4;`
	logData3 := `
# Time: 2020-02-16T19:00:00.000000+08:00
select 5;
# Time: 2020-02-17T18:00:05.000000+08:00
select 6;`
	logData4 := `
# Time: 2020-05-14T19:03:54.314615176+08:00
select 7;`
	logData := []string{logData0, logData1, logData2, logData3, logData4}

	fileName0 := "tidb-slow-query-2020-02-14T19-04-05.01.log"
	fileName1 := "tidb-slow-query-2020-02-15T19-04-05.01.log"
	fileName2 := "tidb-slow-query-2020-02-16T19-04-05.01.log"
	fileName3 := "tidb-slow-query-2020-02-17T18-00-05.01.log"
	fileName4 := "tidb-slow-query.log"
	fileNames := []string{fileName0, fileName1, fileName2, fileName3, fileName4}
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Log.SlowQueryFile = fileName4
	})

	prepareLogs(t, logData, fileNames)
	defer func() {
		removeFiles(t, fileNames)
	}()
	tk := testkit.NewTestKit(t, store)
	loc, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	tk.Session().GetSessionVars().TimeZone = loc
	tk.MustExec("use information_schema")
	cases := []struct {
		prepareSQL string
		sql        string
		result     []string
	}{
		{
			sql:    "select count(*),min(time),max(time) from %s where time > '2019-01-26 21:51:00' and time < now()",
			result: []string{"7|2020-02-15 18:00:01.000000|2020-05-14 19:03:54.314615"},
		},
		{
			sql:    "select count(*),min(time),max(time) from %s where time > '2020-02-15 19:00:00' and time < '2020-02-16 18:00:02'",
			result: []string{"2|2020-02-15 19:00:05.000000|2020-02-16 18:00:01.000000"},
		},
		{
			sql:    "select count(*),min(time),max(time) from %s where time > '2020-02-16 18:00:02' and time < '2020-02-17 17:00:00'",
			result: []string{"2|2020-02-16 18:00:05.000000|2020-02-16 19:00:00.000000"},
		},
		{
			sql:    "select count(*),min(time),max(time) from %s where time > '2020-02-16 18:00:02' and time < '2020-02-17 20:00:00'",
			result: []string{"3|2020-02-16 18:00:05.000000|2020-02-17 18:00:05.000000"},
		},
		{
			sql:    "select count(*),min(time),max(time) from %s",
			result: []string{"7|2020-02-15 18:00:01.000000|2020-05-14 19:03:54.314615"},
		},
		{
			sql:    "select count(*),min(time),max(time) from %s where time > '2020-02-16 20:00:00'",
			result: []string{"2|2020-02-17 18:00:05.000000|2020-05-14 19:03:54.314615"},
		},
		{
			sql:    "select count(*) from %s where time > '2020-02-17 20:00:00'",
			result: []string{"1"},
		},
		{
			sql:    "select count(*) from %s where time > '1980-01-11 00:00:00'",
			result: []string{"7"},
		},
		{
			sql:    "select count(*) from %s where time < '2024-01-01 00:00:00'",
			result: []string{"7"},
		},
		{
			sql:    "select query from %s where time > '2019-01-26 21:51:00' and time < now()",
			result: []string{"select 1;", "select 2;", "select 3;", "select 4;", "select 5;", "select 6;", "select 7;"},
		},
		// Test for different timezone.
		{
			prepareSQL: "set @@time_zone = '+00:00'",
			sql:        "select time from %s where time = '2020-02-17 10:00:05.000000'",
			result:     []string{"2020-02-17 10:00:05.000000"},
		},
		{
			prepareSQL: "set @@time_zone = '+02:00'",
			sql:        "select time from %s where time = '2020-02-17 12:00:05.000000'",
			result:     []string{"2020-02-17 12:00:05.000000"},
		},
		// Test for issue 17224
		{
			prepareSQL: "set @@time_zone = '+08:00'",
			sql:        "select time from %s where time = '2020-05-14 19:03:54.314615'",
			result:     []string{"2020-05-14 19:03:54.314615"},
		},
	}
	for _, cas := range cases {
		if len(cas.prepareSQL) > 0 {
			tk.MustExec(cas.prepareSQL)
		}
		sql := fmt.Sprintf(cas.sql, "slow_query")
		tk.MustQuery(sql).Check(testkit.RowsWithSep("|", cas.result...))
		sql = fmt.Sprintf(cas.sql, "cluster_slow_query")
		tk.MustQuery(sql).Check(testkit.RowsWithSep("|", cas.result...))
	}

	executor.DashboardSlowLogReadBlockCnt4Test = 0
	// 2020-02-16T00:00:00.000000+08:00
	unixTimeStart := time.Date(2020, 2, 16, 0, 0, 0, 0, time.FixedZone("CST", 8*3600))
	// 2020-02-17T00:00:00.000000+08:00
	unixTimeEnd := time.Date(2020, 2, 17, 0, 0, 0, 0, time.FixedZone("CST", 8*3600))
	// check dashboard query pattern. Only reduce limit to check if it works.
	sql := fmt.Sprintf(`SELECT Digest, Query, Conn_ID, (UNIX_TIMESTAMP(Time) + 0E0) AS timestamp, Query_time, Mem_max
				FROM INFORMATION_SCHEMA.CLUSTER_SLOW_QUERY
                WHERE Time BETWEEN FROM_UNIXTIME(%d) AND FROM_UNIXTIME(%d)
                ORDER BY Time DESC LIMIT 2`, unixTimeStart.Unix(), unixTimeEnd.Unix())
	rows := tk.MustQuery(sql).Rows()
	require.Equal(t, 2, len(rows))
	require.Equal(t, "select 5;", rows[0][1])
	require.Equal(t, "select 4;", rows[1][1])
	// 3 means we read 2 blocks of logData3, and last block of logData2
	require.EqualValues(t, 3, executor.DashboardSlowLogReadBlockCnt4Test)
}

func TestIssue20236(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := createRPCServer(t, dom)
	defer srv.Stop()

	logData0 := ""
	logData1 := `
# Time: 2020-02-15T18:00:01.000000+08:00
select 1;
# Time: 2020-02-15T19:00:05.000000+08:00
select 2;
# Time: 2020-02-15T20:00:05.000000+08:00`
	logData2 := `select 3;
# Time: 2020-02-16T18:00:01.000000+08:00
select 4;
# Time: 2020-02-16T18:00:05.000000+08:00
select 5;`
	logData3 := `
# Time: 2020-02-16T19:00:00.000000+08:00
select 6;
# Time: 2020-02-17T18:00:05.000000+08:00
select 7;
# Time: 2020-02-17T19:00:00.000000+08:00`
	logData4 := `select 8;
# Time: 2020-02-17T20:00:00.000000+08:00
select 9
# Time: 2020-05-14T19:03:54.314615176+08:00
select 10;`
	logData := []string{logData0, logData1, logData2, logData3, logData4}

	fileName0 := "tidb-slow-20236-2020-02-14T19-04-05.01.log"
	fileName1 := "tidb-slow-20236-2020-02-15T19-04-05.01.log"
	fileName2 := "tidb-slow-20236-2020-02-16T19-04-05.01.log"
	fileName3 := "tidb-slow-20236-2020-02-17T18-00-05.01.log"
	fileName4 := "tidb-slow-20236.log"
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Log.SlowQueryFile = fileName4
	})
	for k := range 2 {
		func() {
			// k = 0 for normal files
			// k = 1 for compressed files
			var fileNames []string
			if k == 0 {
				fileNames = []string{fileName0, fileName1, fileName2, fileName3, fileName4}
			} else {
				fileNames = []string{fileName0 + ".gz", fileName1 + ".gz", fileName2 + ".gz", fileName3 + ".gz", fileName4}
			}
			prepareLogs(t, logData, fileNames)
			defer removeFiles(t, fileNames)
			tk := testkit.NewTestKit(t, store)
			loc, err := time.LoadLocation("Asia/Shanghai")
			require.NoError(t, err)
			tk.Session().GetSessionVars().TimeZone = loc
			tk.MustExec("use information_schema")
			cases := []struct {
				prepareSQL string
				sql        string
				result     []string
			}{
				{
					prepareSQL: "set @@time_zone = '+08:00'",
					sql:        "select time from cluster_slow_query where time > '2020-02-17 12:00:05.000000' and time < '2020-05-14 20:00:00.000000'",
					result:     []string{"2020-02-17 18:00:05.000000", "2020-02-17 19:00:00.000000", "2020-05-14 19:03:54.314615"},
				},
				{
					prepareSQL: "set @@time_zone = '+08:00'",
					sql:        "select time from cluster_slow_query where time > '2020-02-17 12:00:05.000000' and time < '2020-05-14 20:00:00.000000' order by time desc",
					result:     []string{"2020-05-14 19:03:54.314615", "2020-02-17 19:00:00.000000", "2020-02-17 18:00:05.000000"},
				},
				{
					prepareSQL: "set @@time_zone = '+08:00'",
					sql:        "select time from cluster_slow_query where (time > '2020-02-15 18:00:00' and time < '2020-02-15 20:00:00') or (time > '2020-02-17 18:00:00' and time < '2020-05-14 20:00:00') order by time",
					result:     []string{"2020-02-15 18:00:01.000000", "2020-02-15 19:00:05.000000", "2020-02-17 18:00:05.000000", "2020-02-17 19:00:00.000000", "2020-05-14 19:03:54.314615"},
				},
				{
					prepareSQL: "set @@time_zone = '+08:00'",
					sql:        "select time from cluster_slow_query where (time > '2020-02-15 18:00:00' and time < '2020-02-15 20:00:00') or (time > '2020-02-17 18:00:00' and time < '2020-05-14 20:00:00') order by time desc",
					result:     []string{"2020-05-14 19:03:54.314615", "2020-02-17 19:00:00.000000", "2020-02-17 18:00:05.000000", "2020-02-15 19:00:05.000000", "2020-02-15 18:00:01.000000"},
				},
				{
					prepareSQL: "set @@time_zone = '+08:00'",
					sql:        "select count(*) from cluster_slow_query where time > '2020-02-15 18:00:00.000000' and time < '2020-05-14 20:00:00.000000' order by time desc",
					result:     []string{"9"},
				},
				{
					prepareSQL: "set @@time_zone = '+08:00'",
					sql:        "select count(*) from cluster_slow_query where (time > '2020-02-16 18:00:00' and time < '2020-05-14 20:00:00') or (time > '2020-02-17 18:00:00' and time < '2020-05-17 20:00:00')",
					result:     []string{"6"},
				},
				{
					prepareSQL: "set @@time_zone = '+08:00'",
					sql:        "select count(*) from cluster_slow_query where time > '2020-02-16 18:00:00.000000' and time < '2020-02-17 20:00:00.000000' order by time desc",
					result:     []string{"5"},
				},
				{
					prepareSQL: "set @@time_zone = '+08:00'",
					sql:        "select time from cluster_slow_query where time > '2020-02-16 18:00:00.000000' and time < '2020-05-14 20:00:00.000000' order by time desc limit 3",
					result:     []string{"2020-05-14 19:03:54.314615", "2020-02-17 19:00:00.000000", "2020-02-17 18:00:05.000000"},
				},
			}
			for _, cas := range cases {
				if len(cas.prepareSQL) > 0 {
					tk.MustExec(cas.prepareSQL)
				}
				tk.MustQuery(cas.sql).Check(testkit.RowsWithSep("|", cas.result...))
			}
		}()
	}
}

func TestSQLDigestTextRetriever(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := createRPCServer(t, dom)
	defer srv.Stop()

	tkInit := testkit.NewTestKit(t, store)
	tkInit.MustExec("use test")
	tkInit.MustExec("set global tidb_enable_stmt_summary = 1")
	tkInit.MustQuery("select @@global.tidb_enable_stmt_summary").Check(testkit.Rows("1"))
	tkInit.MustExec("drop table if exists test_sql_digest_text_retriever")
	tkInit.MustExec("create table test_sql_digest_text_retriever (id int primary key, v int)")

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	tk.MustExec("insert into test_sql_digest_text_retriever values (1, 1)")

	insertNormalized, insertDigest := parser.NormalizeDigest("insert into test_sql_digest_text_retriever values (1, 1)")
	_, updateDigest := parser.NormalizeDigest("update test_sql_digest_text_retriever set v = v + 1 where id = 1")
	r := &expression.SQLDigestTextRetriever{
		SQLDigestsMap: map[string]string{
			insertDigest.String(): "",
			updateDigest.String(): "",
		},
	}

	err := r.RetrieveLocal(context.Background(), tk.Session().GetRestrictedSQLExecutor())
	require.NoError(t, err)
	require.Equal(t, insertNormalized, r.SQLDigestsMap[insertDigest.String()])
	require.Equal(t, "", r.SQLDigestsMap[updateDigest.String()])
}

func prepareLogs(t *testing.T, logData []string, fileNames []string) {
	writeFile := func(file string, data string) {
		if strings.HasSuffix(file, ".gz") {
			f, err := os.Create(file)
			require.NoError(t, err)
			gz := gzip.NewWriter(f)
			_, err = gz.Write([]byte(data))
			require.NoError(t, err)
			require.NoError(t, gz.Close())
			require.NoError(t, f.Close())
		} else {
			f, err := os.OpenFile(file, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
			require.NoError(t, err)
			_, err = f.Write([]byte(data))
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}
	}

	for i, log := range logData {
		writeFile(fileNames[i], log)
	}
}

func removeFiles(t *testing.T, fileNames []string) {
	for _, fileName := range fileNames {
		require.NoError(t, os.Remove(fileName))
	}
}

func TestClusterTableSlowQuerySessionConnectAttrs(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := createRPCServer(t, dom)
	defer srv.Stop()

	logData := `
# Time: 2024-01-15T10:00:00.000000+08:00
# Txn_start_ts: 123456789
# User@Host: root[root] @ localhost [127.0.0.1]
# Query_time: 0.5
# Digest: 42a1c8aae6f133e934d4bf0147491709a8812ea05ff8819ec522780fe657b772
# Is_internal: false
# Succ: true
` + testutil.DefaultSessionConnectAttrsSlowLogLine() + `
select * from t;`
	fileName := "tidb-slow-query-attrs.log"
	prepareLogs(t, []string{logData}, []string{fileName})
	defer removeFiles(t, []string{fileName})

	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Log.SlowQueryFile = fileName
	})

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use information_schema")

	// Verify Session_connect_attrs column is present in cluster_slow_query as well.
	clusterRows := tk.MustQuery("select Session_connect_attrs from information_schema.cluster_slow_query " +
		"where time > '2024-01-01 00:00:00' and query = 'select * from t;'").Rows()
	require.Len(t, clusterRows, 1)
	clusterAttrsStr := clusterRows[0][0].(string)
	testutil.RequireContainsDefaultSessionConnectAttrs(t, clusterAttrsStr)
}
