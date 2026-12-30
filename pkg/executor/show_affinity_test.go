// Copyright 2025 PingCAP, Inc.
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
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	pdhttp "github.com/tikv/pd/client/http"
)

type mockPDCliForAffinity struct {
	pdhttp.Client
	mock.Mock
}

func (m *mockPDCliForAffinity) GetAllAffinityGroups(ctx context.Context) (map[string]*pdhttp.AffinityGroupState, error) {
	args := m.Called(ctx)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(map[string]*pdhttp.AffinityGroupState), args.Error(1)
}

func (m *mockPDCliForAffinity) GetAffinityGroups(ctx context.Context, ids []string) (map[string]*pdhttp.AffinityGroupState, error) {
	args := m.Called(ctx, ids)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(map[string]*pdhttp.AffinityGroupState), args.Error(1)
}

func TestShowAffinity(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Clean up
	tk.MustExec("drop table if exists t1, t2, t3")
	tk.MustExec("drop database if exists db2")

	// Test 1: Show affinity with no affinity tables - should return empty
	result := tk.MustQuery("show affinity")
	require.Equal(t, 0, len(result.Rows()))

	// Test 2: Create table with table-level affinity
	tk.MustExec("create table t1 (id int) affinity='table'")
	defer tk.MustExec("drop table if exists t1")

	result = tk.MustQuery("show affinity")
	rows := result.Rows()
	require.Equal(t, 1, len(rows))
	require.Equal(t, "test", rows[0][0])  // Db_name
	require.Equal(t, "t1", rows[0][1])    // Table_name
	require.Equal(t, "<nil>", rows[0][2]) // Partition_name (NULL for table-level)

	// Test 3: Create partitioned table with partition-level affinity
	tk.MustExec(`create table t2 (id int) affinity='partition'
		PARTITION BY RANGE (id) (
			PARTITION p0 VALUES LESS THAN (100),
			PARTITION p1 VALUES LESS THAN (200),
			PARTITION p2 VALUES LESS THAN MAXVALUE
		)`)
	defer tk.MustExec("drop table if exists t2")

	result = tk.MustQuery("show affinity")
	rows = result.Rows()
	require.Greater(t, len(rows), 1) // Should have t1 + partitions of t2

	// Count rows for t2 (should be 3 partitions)
	t2Count := 0
	for _, row := range rows {
		if row[1] == "t2" {
			t2Count++
			require.NotEqual(t, "", row[2]) // Partition_name should not be empty
		}
	}
	require.Equal(t, 3, t2Count)

	// Test 4: Create table without affinity - should not appear
	tk.MustExec("create table t3 (id int)")
	defer tk.MustExec("drop table if exists t3")

	result = tk.MustQuery("show affinity")
	rows = result.Rows()
	for _, row := range rows {
		require.NotEqual(t, "t3", row[1]) // t3 should not appear
	}

	// Test 5: Test LIKE filter by table name
	tk.MustExec("create table affinity_test (id int) affinity='table'")
	defer tk.MustExec("drop table if exists affinity_test")

	// First, verify all tables are present
	result = tk.MustQuery("show affinity")
	rows = result.Rows()
	require.Greater(t, len(rows), 0, "should have at least one table with affinity")

	// Filter by exact table name using LIKE
	result = tk.MustQuery("show affinity like 't1'")
	rows = result.Rows()
	if len(rows) > 0 {
		require.Equal(t, "t1", rows[0][1]) // row[1] is table_name
	}
	// Filter by table name using CONCAT expression
	result = tk.MustQuery("show affinity like concat('t', '1')")
	rows = result.Rows()
	require.Equal(t, 1, len(rows), "CONCAT LIKE should match table t1")
	require.Equal(t, "t1", rows[0][1])
	// Database name should not match the table-name filter
	result = tk.MustQuery("show affinity like concat('te', 'st')")
	require.Equal(t, 0, len(result.Rows()), "database name should not match")
	result = tk.MustQuery("show affinity like 'affinity_test'")
	rows = result.Rows()
	require.Equal(t, 1, len(rows), "should match exactly one table")
	require.Equal(t, "affinity_test", rows[0][1]) // Should match affinity_test table

	// Test wildcard pattern - should match t1, t2 (and its partitions)
	result = tk.MustQuery("show affinity like 't%'")
	rows = result.Rows()
	require.Greater(t, len(rows), 0)
	for _, row := range rows {
		// All returned tables should start with 't'
		tableName := row[1].(string)
		require.True(t, len(tableName) > 0 && tableName[0] == 't',
			"table name should start with 't', got: %s", tableName)
	}

	// Test 6: Test WHERE clause filter by table name
	// Filter by exact table name using WHERE with = operator
	result = tk.MustQuery("show affinity where Table_name = 't1'")
	rows = result.Rows()
	require.Equal(t, 1, len(rows), "should match exactly one table")
	require.Equal(t, "t1", rows[0][1])

	result = tk.MustQuery("show affinity where Table_name = 'affinity_test'")
	rows = result.Rows()
	require.Equal(t, 1, len(rows), "should match exactly one table")
	require.Equal(t, "affinity_test", rows[0][1])

	// Filter by table name using WHERE with != operator
	result = tk.MustQuery("show affinity where Table_name != 't1'")
	rows = result.Rows()
	require.Greater(t, len(rows), 0, "should have at least one table")
	for _, row := range rows {
		require.NotEqual(t, "t1", row[1], "should not include t1")
	}

	// Filter by table name using WHERE with LIKE operator
	result = tk.MustQuery("show affinity where Table_name like 't%'")
	rows = result.Rows()
	require.Greater(t, len(rows), 0)
	for _, row := range rows {
		tableName := row[1].(string)
		require.True(t, len(tableName) > 0 && tableName[0] == 't',
			"table name should start with 't', got: %s", tableName)
	}

	// Filter by table name using WHERE with IN operator
	result = tk.MustQuery("show affinity where Table_name in ('t1', 't2')")
	rows = result.Rows()
	require.Greater(t, len(rows), 0)
	for _, row := range rows {
		tableName := row[1].(string)
		require.True(t, tableName == "t1" || tableName == "t2",
			"table name should be t1 or t2, got: %s", tableName)
	}

	// Test combined WHERE conditions with AND
	result = tk.MustQuery("show affinity where Table_name = 't2' and Partition_name != ''")
	rows = result.Rows()
	require.Equal(t, 3, len(rows), "should have 3 partitions of t2")
	for _, row := range rows {
		require.Equal(t, "t2", row[1])
		require.NotEqual(t, "", row[2], "partition name should not be empty")
	}

	// Test WHERE with Db_name filter
	result = tk.MustQuery("show affinity where Db_name = 'test'")
	rows = result.Rows()
	require.Greater(t, len(rows), 0)
	for _, row := range rows {
		require.Equal(t, "test", row[0])
	}
}

func TestShowAffinityColumns(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t1")
	// Step 1: Create table first
	tk.MustExec("create table t1 (id int) affinity='table'")
	defer tk.MustExec("drop table if exists t1")

	// Step 2: Get actual table ID from session
	is := tk.Session().GetLatestInfoSchema()
	tbl, err := is.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("t1"))
	require.NoError(t, err)
	groupID := ddl.GetTableAffinityGroupID(store.GetCodec(), tbl.ID)

	// Step 3: Set up mock PD client
	mockCli := &mockPDCliForAffinity{}
	recoverFn := affinity.SetPDClientForTest(mockCli)
	defer recoverFn()

	// Step 4: Request only the codec-aware group ID, including for a filtered query.
	mockCli.On("GetAffinityGroups", mock.Anything, []string{groupID}).Return(
		map[string]*pdhttp.AffinityGroupState{
			groupID: {
				AffinityGroup: pdhttp.AffinityGroup{
					LeaderStoreID: 1,
					VoterStoreIDs: []uint64{1, 2, 3},
				},
				Phase:               "stable",
				RegionCount:         10,
				AffinityRegionCount: 9,
			},
		}, nil,
	).Twice()

	// Step 5: Execute query and verify results
	result := tk.MustQuery("show affinity")
	require.Len(t, result.Rows()[0], 9)

	rows := result.Rows()
	require.Equal(t, 1, len(rows))
	row := rows[0]

	// Db_name
	require.Equal(t, "test", row[0])
	// Table_name
	require.Equal(t, "t1", row[1])
	// Partition_name
	require.Equal(t, "<nil>", row[2])
	// Leader_store_id
	require.Equal(t, "1", row[3])
	// Voter_store_ids
	require.Equal(t, "1,2,3", row[4])
	// Status
	require.Equal(t, "Stable", row[5])
	// Region_count
	require.Equal(t, "10", row[6])
	// Affinity_region_count
	require.Equal(t, "9", row[7])
	// An omitted BalancePolicy uses the PD default.
	require.Equal(t, "auto", row[8])

	tk.MustExec(`create table t2 (id int) affinity='partition'
		partition by range (id) (
			partition p0 values less than (100),
			partition p1 values less than maxvalue
		)`)
	defer tk.MustExec("drop table if exists t2")
	require.Equal(t, rows, tk.MustQuery("show affinity like 't1'").Rows())
	partitioned, err := tk.Session().GetLatestInfoSchema().TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("t2"))
	require.NoError(t, err)
	partitionIDs := make([]string, 0, len(partitioned.Partition.Definitions))
	for _, def := range partitioned.Partition.Definitions {
		partitionIDs = append(partitionIDs, ddl.GetPartitionAffinityGroupID(store.GetCodec(), partitioned.ID, def.ID))
	}
	mockCli.On("GetAffinityGroups", mock.Anything, partitionIDs).Return(map[string]*pdhttp.AffinityGroupState{
		partitionIDs[0]: {
			AffinityGroup: pdhttp.AffinityGroup{ID: partitionIDs[0], LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3}, BalancePolicy: "auto"},
			Phase:         "stable", RegionCount: 10, AffinityRegionCount: 9,
		},
		partitionIDs[1]: {
			AffinityGroup: pdhttp.AffinityGroup{ID: partitionIDs[1], LeaderStoreID: 4, VoterStoreIDs: []uint64{4, 5, 6}, BalancePolicy: "fixed"},
			Phase:         "preparing", RegionCount: 20, AffinityRegionCount: 7,
		},
	}, nil).Once()
	tk.MustQuery("show affinity like 't2'").Sort().Check(testkit.Rows(
		"test t2 p0 1 1,2,3 Stable 10 9 auto",
		"test t2 p1 4 4,5,6 Preparing 20 7 fixed",
	))
	// No matching tables must not issue a PD request (including a full scan).
	require.Empty(t, tk.MustQuery("show affinity like 'missing'").Rows())
	mockCli.AssertExpectations(t)
}

func TestShowAffinitySnapshot(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("insert into mysql.tidb (variable_name, variable_value) values ('tikv_gc_safe_point', '20060102-15:04:05 +0000 UTC')")
	tk.MustExec(`create table p (id int) affinity='partition' partition by range (id)
		(partition p0 values less than (10), partition p1 values less than maxvalue)`)
	tk.MustExec("begin")
	snapshot := tk.Session().GetSessionVars().TxnCtx.StartTS
	tk.MustExec("rollback")
	tk.MustExec("drop table p")
	tk.MustExec("create table current_t (id int) affinity='table'")
	tk.MustQuery("show affinity").CheckAt([]int{0, 1, 2}, testkit.Rows("test current_t <nil>"))

	tk.MustExec("set @@tidb_snapshot = ?", snapshot)
	tk.MustQuery("show affinity").Sort().CheckAt([]int{0, 1, 2}, testkit.Rows(
		"test p p0",
		"test p p1",
	))
}

func TestShowAffinityNullStatus(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t1")
	// Step 1: Create table first
	tk.MustExec("create table t1 (id int) affinity='table'")
	defer tk.MustExec("drop table if exists t1")

	// Step 2: Set up mock PD client
	mockCli := &mockPDCliForAffinity{}
	recoverFn := affinity.SetPDClientForTest(mockCli)
	defer recoverFn()

	// Step 3: Mock PD response with empty map (group not found)
	tbl, err := tk.Session().GetLatestInfoSchema().TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("t1"))
	require.NoError(t, err)
	groupID := ddl.GetTableAffinityGroupID(store.GetCodec(), tbl.ID)
	mockCli.On("GetAffinityGroups", mock.Anything, []string{groupID}).Return(
		map[string]*pdhttp.AffinityGroupState{}, nil,
	).Once()

	// Step 4: Test that all PD-related fields show as native NULL when group not found in PD
	result := tk.MustQuery("show affinity where Balance_policy is null")
	rows := result.Rows()
	require.Equal(t, 1, len(rows))
	require.Equal(t, "test", rows[0][0])  // Db_name
	require.Equal(t, "t1", rows[0][1])    // Table_name
	require.Equal(t, "<nil>", rows[0][2]) // Partition_name
	require.Equal(t, "<nil>", rows[0][3]) // Leader_store_id should be NULL
	require.Equal(t, "<nil>", rows[0][4]) // Voter_store_ids should be NULL
	require.Equal(t, "<nil>", rows[0][5]) // Status should be NULL (native NULL, not string "NULL")
	require.Equal(t, "<nil>", rows[0][6]) // Region_count should be NULL
	require.Equal(t, "<nil>", rows[0][7]) // Affinity_region_count should be NULL
	require.Equal(t, "<nil>", rows[0][8]) // Balance_policy should be NULL
	mockCli.AssertExpectations(t)
}

func TestShowAffinityPrivilege(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	tk.MustExec("create database secret_db")
	tk.MustExec("create database pub_db")
	tk.MustExec("create table secret_db.secret_t (id int) affinity='table'")
	tk.MustExec(`create table pub_db.part_t (id int) affinity='partition'
		partition by range (id) (
			partition p0 values less than (100),
			partition p1 values less than maxvalue
		)`)
	tk.MustExec("create user nopriv")
	user := testkit.NewTestKit(t, store)
	require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "nopriv", Hostname: "%"}, nil, nil, nil))

	t.Run("no privileges", func(t *testing.T) {
		mockCli := &mockPDCliForAffinity{}
		// Check row visibility as well as the absence of PD requests.
		mockCli.On("GetAffinityGroups", mock.Anything, mock.Anything).Return(
			map[string]*pdhttp.AffinityGroupState{}, nil,
		).Maybe()
		restore := affinity.SetPDClientForTest(mockCli)
		defer restore()

		user.MustQuery("show placement").Check(testkit.Rows())
		user.MustQuery("show databases like '%_db'").Check(testkit.Rows())
		require.Empty(t, user.MustQuery("show affinity").Rows())
		mockCli.AssertNotCalled(t, "GetAffinityGroups", mock.Anything, mock.Anything)
		mockCli.AssertNotCalled(t, "GetAllAffinityGroups", mock.Anything)
	})

	tbl, err := tk.Session().GetLatestInfoSchema().TableInfoByName(ast.NewCIStr("pub_db"), ast.NewCIStr("part_t"))
	require.NoError(t, err)
	ids := make([]string, 0, len(tbl.Partition.Definitions))
	for _, def := range tbl.Partition.Definitions {
		ids = append(ids, ddl.GetPartitionAffinityGroupID(store.GetCodec(), tbl.ID, def.ID))
	}
	checkVisible := func(t *testing.T) {
		mockCli := &mockPDCliForAffinity{}
		mockCli.On("GetAffinityGroups", mock.Anything, ids).Return(
			map[string]*pdhttp.AffinityGroupState{}, nil,
		).Times(3)
		restore := affinity.SetPDClientForTest(mockCli)
		defer restore()
		for _, sql := range []string{"show affinity", "show affinity like 'part%'", "show affinity where Table_name = 'part_t'"} {
			user.MustQuery(sql).Sort().Check(testkit.Rows(
				"pub_db part_t p0 <nil> <nil> <nil> <nil> <nil> <nil>",
				"pub_db part_t p1 <nil> <nil> <nil> <nil> <nil> <nil>",
			))
		}
		mockCli.AssertExpectations(t)
		mockCli.AssertNotCalled(t, "GetAllAffinityGroups", mock.Anything)
	}

	tk.MustExec("grant select on pub_db.part_t to nopriv")
	t.Run("table privilege", checkVisible)
	tk.MustExec("revoke select on pub_db.part_t from nopriv")
	tk.MustExec("create role affinity_reader")
	tk.MustExec("grant select on pub_db.part_t to affinity_reader")
	tk.MustExec("grant affinity_reader to nopriv")
	user.MustExec("set role affinity_reader")
	t.Run("active role", checkVisible)
}

func TestShowAffinityCrossDatabaseRename(t *testing.T) {
	cacheSize := vardef.SchemaCacheSize.Load()
	vardef.SchemaCacheSize.Store(64 << 20)
	t.Cleanup(func() { vardef.SchemaCacheSize.Store(cacheSize) })
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database z_db")
	tk.MustExec("create database a_db")
	tk.MustExec("create table z_db.t1(a int) affinity='table'")
	tk.MustExec("insert into z_db.t1 values(1),(2)")
	before := tk.MustQuery("show affinity where Db_name='z_db'").Rows()
	require.Len(t, before, 1)
	tk.MustExec("rename table z_db.t1 to a_db.t1")
	after := tk.MustQuery("show affinity where Db_name='a_db'").Rows()
	require.Len(t, after, 1)
	require.Equal(t, "a_db", after[0][0])
	require.Equal(t, before[0][1:], after[0][1:])
	tk.MustQuery("show affinity where Db_name='z_db'").Check(testkit.Rows())
	tk.MustQuery("select * from a_db.t1 order by a").Check(testkit.Rows("1", "2"))
}
