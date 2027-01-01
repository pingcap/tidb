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

package affinitytablegroup

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tikvutil "github.com/tikv/client-go/v2/util"
)

func (e *testEnv) tableInDB(db, name string) *model.TableInfo {
	tbl, err := e.dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr(db), ast.NewCIStr(name))
	require.NoError(e, err)
	return tbl.Meta()
}

func (e *testEnv) table(name string) *model.TableInfo {
	return e.tableInDB("test", name)
}

func (e *testEnv) enableRecovery() {
	originGC := ddlutil.IsEmulatorGCEnable()
	ddlutil.EmulatorGCDisable()
	e.T.Cleanup(func() {
		if originGC {
			ddlutil.EmulatorGCEnable()
		} else {
			ddlutil.EmulatorGCDisable()
		}
	})
	safePoint := time.Now().Add(-48 * time.Hour).Format(tikvutil.GCTimeFormat)
	e.tk.MustExec("delete from mysql.tidb where variable_name in ('tikv_gc_safe_point', 'tikv_gc_enable')")
	e.tk.MustExec(fmt.Sprintf(
		"insert high_priority into mysql.tidb values ('tikv_gc_safe_point', '%[1]s', '') on duplicate key update variable_value = '%[1]s'",
		safePoint,
	))
}

func (e *testEnv) nextSlot(group *model.AffinityTableGroupInfo) int64 {
	slot, err := e.meta().GetAffinityTableGroupNextSlot(group.ID)
	require.NoError(e, err)
	return slot
}

// requireMember checks the reference to the group and the physical IDs of a
// member table, and returns its slot.
func (e *testEnv) requireMember(name string, group *model.AffinityTableGroupInfo) int64 {
	tblInfo := e.table(name)
	require.Equal(e, &model.TableAffinityInfo{Level: "partition_group", GroupID: group.ID, GroupName: group.Name.O}, tblInfo.Affinity)
	require.Len(e, tblInfo.Partition.Definitions, int(group.Partitions))
	slot := tblInfo.Partition.Definitions[0].ID - group.StartID
	require.GreaterOrEqual(e, slot, int64(0))
	require.Less(e, slot, e.nextSlot(group))
	for i, def := range tblInfo.Partition.Definitions {
		require.Equal(e, group.StartID+int64(i)*group.MemberSlots+slot, def.ID)
	}
	return slot
}

func TestCreateMemberTable(t *testing.T) {
	e := newTestEnv(t)
	e.tk.MustExec("create affinity table group `G``1` partitions 3 member_slots = 10")
	group := e.group("g`1")

	before := e.globalID()
	e.tk.MustExec("create table t0 (a int, b int, primary key (a, b) clustered, key (b)) affinity table group = `g``1` partition by hash (a) partitions 3")
	e.tk.MustQuery("show warnings").Check(testkit.Rows())
	require.EqualValues(t, 0, e.requireMember("t0", group))
	// Only the table and the job take global IDs.
	require.Equal(t, before+1, e.table("t0").ID)
	require.Equal(t, before+2, e.globalID())
	e.tk.MustExec("insert into t0 values (1, 1), (2, 2), (3, 3)")
	e.tk.MustQuery("select a from t0 partition (p1)").Check(testkit.Rows("1"))

	// The allowed variants, which are recreated from SHOW CREATE TABLE. A retry of
	// the submission takes no other slot.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/jobsubmit/mockGenGIDRetryableError", "1*return(true)")
	e.tk.MustExec("create table t1 (a tinyint unsigned, b bigint as (a) stored) shard_row_id_bits = 2 affinity table group 'G`1' " +
		"partition by linear hash (b) (partition x, partition y comment 'c', partition z)")
	require.EqualValues(t, 1, e.requireMember("t1", group))
	createSQL := e.tk.MustQuery("show create table t1").Rows()[0][1].(string)
	require.Contains(t, createSQL, "/*T![affinity_table_group] AFFINITY TABLE GROUP=`G``1` */\nPARTITION BY HASH (`b`)\n(PARTITION `x`")
	e.tk.MustExec(strings.Replace(createSQL, "`t1`", "`t2`", 1))
	require.EqualValues(t, 2, e.requireMember("t2", group))
	e.tk.MustQuery("select tidb_affinity from information_schema.tables where table_name = 't2'").Check(testkit.Rows("partition_group"))

	// An existing table takes no slot, whatever the state of the switch is.
	e.tk.MustExec("set global tidb_enable_affinity_table_group = off")
	const ifNotExists = "create table if not exists t2 (a int) affinity table group = `g``1` partition by hash (a) partitions 3"
	e.tk.MustExec(ifNotExists)
	e.tk.MustQuery("show warnings").Check(testkit.Rows("Note 1050 Table 'test.t2' already exists"))
	require.EqualValues(t, 3, e.nextSlot(group))
	e.tk.MustExec("set global tidb_enable_affinity_table_group = on")

	// Dropping a member does not return its slot.
	e.tk.MustExec("drop table t2")
	e.tk.MustExec(ifNotExists)
	require.EqualValues(t, 3, e.requireMember("t2", group))

	// The last slot leaves less than 10% of the slots.
	for i := 4; i < 9; i++ {
		e.tk.MustExec(fmt.Sprintf("create table s%d (a int) affinity table group = `g``1` partition by hash (a) partitions 3", i))
		e.tk.MustQuery("show warnings").Check(testkit.Rows())
	}
	e.tk.MustExec("create table s9 (a int) affinity table group = `g``1` partition by hash (a) partitions 3")
	e.tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 affinity table group 'G`1' has 0 of 10 member slots left"))
	before = e.globalID()
	e.tk.MustGetErrCode("create table s10 (a int) affinity table group = `g``1` partition by hash (a) partitions 3", errno.ErrAffinityTableGroupSlotsUsedUp)
	require.Equal(t, before, e.globalID())
	require.Equal(t, e.pdGroups(group), e.pd.snapshot())
}

func TestMemberTableAdmission(t *testing.T) {
	e := newTestEnv(t)
	config.UpdateGlobal(func(conf *config.Config) { conf.EnableStorageClass = true })
	defer config.UpdateGlobal(func(conf *config.Config) { conf.EnableStorageClass = false })
	e.tk.MustExec("create affinity table group g partitions 2 member_slots = 100")
	group := e.group("g")
	e.tk.MustExec("create placement policy p followers = 1")
	defer e.tk.MustExec("drop placement policy p")
	e.tk.MustExec("create database db_policy placement policy = p")
	defer e.tk.MustExec("drop database db_policy")
	e.tk.MustExec("create table parent (a int primary key)")

	const hash = " affinity table group = g partition by hash (a) partitions 2"
	before := e.globalID()
	for _, tc := range []struct {
		sql     string
		code    int
		message string
	}{
		{"t (a int) affinity table group = g", errno.ErrAffinityTableGroupMember, "HASH"},
		{"t (a int) affinity table group = g partition by key (a) partitions 2", errno.ErrAffinityTableGroupMember, "HASH"},
		{"t (a int) affinity table group = g partition by hash (a) partitions 3", errno.ErrAffinityTableGroupMember, "3 partitions, but the group has 2"},
		{"t (a int) affinity table group = g partition by hash (a+1) partitions 2", errno.ErrAffinityTableGroupMember, "integer column"},
		{"t (a year)" + hash, errno.ErrAffinityTableGroupMember, "integer column"},
		{"t (a bit(8))" + hash, errno.ErrAffinityTableGroupMember, "integer column"},
		{"t (a varchar(8))" + hash, errno.ErrFieldTypeNotAllowedAsPartitionField, ""},
		{"t (b int, a int as (b) virtual)" + hash, errno.ErrAffinityTableGroupMember, "virtual generated column"},
		{"t (a int, b int, unique key (b))" + hash, errno.ErrGlobalIndexNotExplicitlySet, ""},
		{"t (a int, b int, unique key (b) global)" + hash, errno.ErrAffinityTableGroupMember, "global index 'b'"},
		{"t (a int, foreign key (a) references parent (a))" + hash, errno.ErrForeignKeyOnPartitioned, ""},
		{"t (a int, foreign key (a) references missing (a))" + hash, errno.ErrForeignKeyOnPartitioned, ""},
		{"t (a int, v vector(3), vector index ((vec_cosine_distance(v))))" + hash, errno.ErrAffinityTableGroupMember, "index 'vector_index'"},
		{"t (a int) affinity = 'none'" + hash, errno.ErrAffinityTableGroupMember, "AFFINITY option"},
		{"t (a int primary key clustered) pre_split_regions = 2" + hash, errno.ErrAffinityTableGroupMember, "PRE_SPLIT_REGIONS"},
		{"t (a int)" + hash + " split between (0) and (100) regions 2", errno.ErrAffinityTableGroupMember, "SPLIT"},
		{"t (a int) placement policy = p" + hash, errno.ErrAffinityTableGroupMember, "placement policy 'p'"},
		{"t (a int) affinity table group = g partition by hash (a) (partition x placement policy = p, partition y)", errno.ErrAffinityTableGroupMember, "of partition 'x'"},
		{"db_policy.t (a int)" + hash, errno.ErrAffinityTableGroupMember, "PLACEMENT POLICY = DEFAULT"},
		{"t (a int) storage_class = 'IA'" + hash, errno.ErrAffinityTableGroupMember, "storage class"},
		{"t (a int) affinity table group = missing partition by hash (a) partitions 2", errno.ErrAffinityTableGroupNotExists, ""},
	} {
		if strings.Contains(tc.sql, "missing (a)") {
			e.tk.MustExec("set foreign_key_checks = 0")
		}
		err := e.tk.ExecToErr("create table " + tc.sql)
		e.tk.MustExec("set foreign_key_checks = 1")
		require.ErrorContains(t, err, fmt.Sprintf(":%d]", tc.code), tc.sql)
		require.ErrorContains(t, err, tc.message, tc.sql)
	}
	for _, sql := range []string{
		"create temporary table t (a int) affinity table group = g",
		"create global temporary table t (a int) affinity table group = g on commit delete rows",
	} {
		e.tk.MustGetErrCode(sql, errno.ErrOptOnTemporaryTable)
	}
	e.tk.MustExec("set global tidb_enable_affinity_table_group = off")
	e.tk.MustGetErrCode("create table t (a int)"+hash, errno.ErrAffinityTableGroupUnavailable)
	e.tk.MustExec("set global tidb_enable_affinity_table_group = on")
	require.Equal(t, before, e.globalID())
	require.Zero(t, e.nextSlot(group))

	e.tk.MustExec("create table db_policy.t (a int) placement policy = default" + hash)
	createSQL := e.tk.MustQuery("show create table db_policy.t").Rows()[0][1].(string)
	require.Contains(t, createSQL, "/*T![placement] PLACEMENT POLICY=DEFAULT */")
	e.tk.MustExec(strings.Replace(createSQL, "`t`", "`db_policy`.`t2`", 1))
	replayed, err := e.dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("db_policy"), ast.NewCIStr("t2"))
	require.NoError(t, err)
	require.Nil(t, replayed.Meta().PlacementPolicyRef)
	require.Equal(t, group.ID, replayed.Meta().Affinity.GroupID)
	require.EqualValues(t, 2, e.nextSlot(group))
	// The session default for pre-splitting is ignored, unlike the table option.
	e.tk.MustExec("set tidb_shard_row_id_bits = 2, tidb_pre_split_regions = 2")
	e.tk.MustExec("create table t (a int)" + hash)
	e.tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 tidb_pre_split_regions is ignored for a member table of an affinity table group"))
	require.Zero(t, e.table("t").PreSplitRegions)
	e.requireMember("t", group)
}

// TestConcurrentMemberTables submits members in one batch with ordinary tables.
func TestConcurrentMemberTables(t *testing.T) {
	e := newTestEnv(t)
	e.tk.MustExec("set global tidb_enable_fast_create_table = on")
	defer e.tk.MustExec("set global tidb_enable_fast_create_table = default")
	e.tk.MustExec("create affinity table group g partitions 2 member_slots = 3")
	group := e.group("g")

	const members = 5
	sqls := []string{"create table n0 (a int)", "create table n1 (a int)"}
	for i := range members {
		sqls = append(sqls, fmt.Sprintf("create table m%d (a int) affinity table group = g partition by hash (a) partitions 2", i))
	}
	var batched atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterGetJobFromLimitCh", func(ch chan *ddl.JobWrapper) {
		if batched.CompareAndSwap(false, true) {
			// Do not use require, which would stop the submitter and hang the statements.
			assert.Eventually(t, func() bool { return len(ch) == len(sqls)-1 }, 10*time.Second, time.Millisecond)
		}
	})
	errs := make([]error, len(sqls))
	var wg sync.WaitGroup
	for i, sql := range sqls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tk := testkit.NewTestKit(t, e.store)
			tk.MustExec("use test")
			errs[i] = tk.ExecToErr(sql)
		}()
	}
	wg.Wait()

	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	slots := make(map[int64]struct{})
	for i, err := range errs[2:] {
		if err == nil {
			slot := e.requireMember(fmt.Sprintf("m%d", i), group)
			require.NotContains(t, slots, slot)
			slots[slot] = struct{}{}
			continue
		}
		// DDLExec reports 8028 instead if another job has already changed the schema version.
		require.Regexp(t, `^\[(ddl:8286|domain:8028)\]`, err.Error())
	}
	require.Equal(t, map[int64]struct{}{0: {}, 1: {}, 2: {}}, slots)
	require.EqualValues(t, 3, e.nextSlot(group))
}

func TestMemberTableAndDropGroup(t *testing.T) {
	e := newTestEnv(t)
	const (
		createGroup = "create affinity table group g partitions 2 member_slots = 10"
		dropGroup   = "drop affinity table group g"
		createTable = "create table t (a int) affinity table group = g partition by hash (a) partitions 2"
	)
	// runDuring submits sql while the first step of a job with the type is about to run.
	runDuring := func(tp model.ActionType, sql, during string) (err, duringErr error) {
		duringTK := testkit.NewTestKit(t, e.store)
		duringTK.MustExec("use test")
		pollTK := testkit.NewTestKit(t, e.store)
		var once sync.Once
		done := make(chan error, 1)
		defer e.onStep(tp, func(*model.Job) {})
		e.onStep(tp, func(*model.Job) {
			once.Do(func() {
				go func() {
					done <- duringTK.ExecToErr(during)
				}()
				// Do not use require, which would stop the DDL worker and hang the statements.
				assert.Eventually(t, func() bool {
					rs, qErr := pollTK.Exec("select count(*) from mysql.tidb_ddl_job")
					if qErr != nil {
						return false
					}
					defer func() { _ = rs.Close() }()
					chk := rs.NewChunk(nil)
					if qErr = rs.Next(context.Background(), chk); qErr != nil || chk.NumRows() == 0 {
						return false
					}
					return chk.GetRow(0).GetInt64(0) == 2
				}, 10*time.Second, 10*time.Millisecond)
			})
		})
		err = e.tk.ExecToErr(sql)
		if err != nil {
			return err, nil
		}
		select {
		case duringErr = <-done:
		case <-time.After(30 * time.Second):
			duringErr = fmt.Errorf("timed out waiting for concurrent DDL: %s", during)
		}
		return err, duringErr
	}

	e.tk.MustExec(createGroup)
	group := e.group("g")
	err, duringErr := runDuring(model.ActionCreateTable, createTable, dropGroup)
	require.NoError(t, err)
	require.ErrorContains(t, duringErr, "[ddl:8285]")
	require.Equal(t, group, e.group("g"))
	e.requireMember("t", group)

	// The executor rejects the statement before it allocates a job ID.
	before := e.globalID()
	e.tk.MustGetErrCode(dropGroup, errno.ErrAffinityTableGroupInUse)
	require.Equal(t, before, e.globalID())
	e.tk.MustExec("drop table t")

	// A creation that waits for the drop fails, although a new group has the same name.
	err, duringErr = runDuring(model.ActionDropAffinityTableGroup, dropGroup, createTable)
	require.NoError(t, err)
	require.ErrorContains(t, duringErr, "[schema:8280]")
	e.requireNoGroup()

	e.tk.MustExec(createGroup)
	require.Zero(t, e.nextSlot(e.group("g")))
	var recreateOnce sync.Once
	e.onStep(model.ActionCreateTable, func(job *model.Job) {
		recreateOnce.Do(func() {
			args, err := model.GetCreateTableArgs(job)
			require.NoError(t, err)
			// The job was submitted for the first group.
			args.TableInfo.Affinity.GroupID = group.ID
			job.FillArgs(args)
			_, err = job.Encode(true)
			require.NoError(t, err)
		})
	})
	e.tk.MustGetErrCode(createTable, errno.ErrAffinityTableGroupNotExists)
	e.tk.MustExec(dropGroup)
}

func TestMemberTableOwnerChecks(t *testing.T) {
	e := newTestEnv(t)
	e.tk.MustExec("create affinity table group g partitions 2 member_slots = 10")
	group := e.group("g")
	const createTable = "create table t (a int) affinity table group = g partition by hash (a) partitions 2"

	for _, tc := range []struct {
		name   string
		change func(defs []model.PartitionDefinition)
	}{
		{"unallocated slot", func(defs []model.PartitionDefinition) {
			for i := range defs {
				defs[i].ID++
			}
		}},
		// The job takes slot 1, so both slots are allocated.
		{"different slots", func(defs []model.PartitionDefinition) { defs[1].ID-- }},
		{"other ordinals", func(defs []model.PartitionDefinition) { defs[0].ID, defs[1].ID = defs[1].ID, defs[0].ID }},
	} {
		e.onStep(model.ActionCreateTable, func(job *model.Job) {
			args, err := model.GetCreateTableArgs(job)
			require.NoError(t, err)
			tc.change(args.TableInfo.Partition.Definitions)
			job.FillArgs(args)
			_, err = job.Encode(true)
			require.NoError(t, err)
		})
		require.ErrorContains(t, e.tk.ExecToErr(createTable), "[ddl:8204]", tc.name)
		require.Equal(t, model.JobStateCancelled, e.lastJob().State, tc.name)
	}

	// A cancelled job keeps its slot and leaves the groups in PD alone.
	e.onStep(model.ActionCreateTable, func(job *model.Job) { require.Equal(t, "successful", e.cancel(job)) })
	e.tk.MustGetErrCode(createTable, errno.ErrCancelledDDLJob)
	require.Equal(t, e.pdGroups(group), e.pd.snapshot())

	e.onStep(model.ActionCreateTable, func(*model.Job) {})
	e.tk.MustExec(createTable)
	require.EqualValues(t, 4, e.requireMember("t", group))
}

// TestMemberTableOtherDDL covers the statements that would break a member or
// treat it as a table with affinity groups of its own.
func TestMemberTableOtherDDL(t *testing.T) {
	e := newTestEnv(t)
	e.tk.MustExec("create affinity table group g partitions 2 member_slots = 10")
	group := e.group("g")
	atomic.StoreUint32(&ddl.EnableSplitTableRegion, 1)
	defer atomic.StoreUint32(&ddl.EnableSplitTableRegion, 0)
	e.tk.MustExec("set tidb_scatter_region = 'table'")
	const definition = " (a int) affinity table group = g partition by hash (a) partitions 2"
	e.tk.MustExec("create table t" + definition)
	e.tk.MustExec("create table ordinary (a int) partition by hash (a) partitions 2")
	countSplits := func(name string) (count int) {
		for _, row := range e.tk.MustQuery("show table " + name + " regions").Rows() {
			for _, def := range e.table(name).Partition.Definitions {
				if strings.HasPrefix(row[1].(string), fmt.Sprintf("t_%d_", def.ID)) {
					count++
				}
			}
		}
		return count
	}
	require.Equal(t, 2, countSplits("ordinary"))
	require.Zero(t, countSplits("t"))

	for _, sql := range []string{
		"create table t2 like t",
		"truncate table t",
		"alter table t truncate partition p0",
		"alter table t affinity = 'none'",
		"alter table t affinity = 'partition'",
		"alter table t affinity_policy = 'fixed'",
		"alter table t partition p0 affinity_policy = 'fixed'",
	} {
		e.tk.MustGetErrCode(sql, errno.ErrAffinityTableGroupMember)
	}
	e.tk.MustExec("insert into t values (1)")
	gidBefore := e.globalID()
	member := e.table("t").Clone()
	member.Name = ast.NewCIStr("t2")
	err := e.dom.DDLExecutor().CreateTableWithInfo(e.tk.Session(), ast.NewCIStr("test"), member, nil, ddl.WithIDAllocated(true))
	require.ErrorContains(t, err, "[ddl:8287]")
	require.ErrorContains(t, err, "preallocated IDs")

	plain := e.table("ordinary").Clone()
	plain.Name = ast.NewCIStr("ordinary2")
	err = e.dom.DDLExecutor().BatchCreateTableWithInfo(e.tk.Session(), ast.NewCIStr("test"), []*model.TableInfo{plain, member.Clone()})
	require.ErrorContains(t, err, "[ddl:8287]")
	require.ErrorContains(t, err, "batch creation")
	require.False(t, e.dom.InfoSchema().TableExists(ast.NewCIStr("test"), ast.NewCIStr("ordinary2")))
	require.False(t, e.dom.InfoSchema().TableExists(ast.NewCIStr("test"), ast.NewCIStr("t2")))

	freshMember := member.Clone()
	freshMember.ID = 0
	for i := range freshMember.Partition.Definitions {
		freshMember.Partition.Definitions[i].ID = 0
	}
	err = e.dom.DDLExecutor().BatchCreateTableWithInfo(e.tk.Session(), ast.NewCIStr("test"), []*model.TableInfo{freshMember})
	require.ErrorContains(t, err, "[ddl:8287]")
	require.ErrorContains(t, err, "batch creation")

	tiFlashMember := freshMember.Clone()
	tiFlashMember.TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1}
	err = e.dom.DDLExecutor().CreateTableWithInfo(e.tk.Session(), ast.NewCIStr("test"), tiFlashMember, nil)
	require.ErrorContains(t, err, "[ddl:8287]")
	require.ErrorContains(t, err, "TiFlash replica")

	wrongNumMember := freshMember.Clone()
	wrongNumMember.Partition.Num = 1
	err = e.dom.DDLExecutor().CreateTableWithInfo(e.tk.Session(), ast.NewCIStr("test"), wrongNumMember, nil)
	require.ErrorContains(t, err, "[ddl:8287]")
	require.ErrorContains(t, err, "HASH partition count is 1")

	err = e.dom.DDLExecutor().BatchCreateTableWithInfo(e.tk.Session(), ast.NewCIStr("test"), []*model.TableInfo{member.Clone()}, ddl.WithIDAllocated(true))
	require.ErrorContains(t, err, "[ddl:8287]")
	require.ErrorContains(t, err, "preallocated IDs")

	existing := e.table("t").Clone()
	require.NoError(t, e.dom.DDLExecutor().BatchCreateTableWithInfo(e.tk.Session(), ast.NewCIStr("test"), []*model.TableInfo{existing}, ddl.WithOnExist(ddl.OnExistIgnore)))

	e.tk.MustQuery("select a from t").Check(testkit.Rows("1"))
	require.Equal(t, gidBefore, e.globalID())
	require.EqualValues(t, 0, e.requireMember("t", group))
	require.EqualValues(t, 1, e.nextSlot(group))

	// Dropping members never touches the groups in PD.
	e.pd.setHook(func(string) error { return pdError("400 Bad Request") })
	e.tk.MustExec("drop table t")
	e.tk.MustExec("create database d")
	e.tk.MustExec("create table d.t" + definition)
	e.tk.MustExec("drop database d")
	e.pd.setHook(nil)
	require.Equal(t, e.pdGroups(group), e.pd.snapshot())
	e.tk.MustExec("drop affinity table group g")
}

func TestRecoverAndFlashbackMemberTable(t *testing.T) {
	e := newTestEnv(t)
	e.enableRecovery()
	e.tk.MustExec("create affinity table group g partitions 2 member_slots = 10")
	group := e.group("g")

	e.tk.MustExec("create table t0 (a int) affinity table group = g partition by hash (a) partitions 2")
	e.tk.MustExec("insert into t0 values (1), (2)")
	origPartIDs := []int64{e.table("t0").Partition.Definitions[0].ID, e.table("t0").Partition.Definitions[1].ID}
	require.EqualValues(t, 0, e.requireMember("t0", group))
	require.EqualValues(t, 1, e.nextSlot(group))

	// Recover while the group is still public and the global switch is OFF:
	// keeps membership, original physical partition IDs, data, and consumes no new slot.
	e.tk.MustExec("drop table t0")
	e.tk.MustExec("set global tidb_enable_affinity_table_group = off")
	e.pd.setHook(func(string) error { return pdError("400 Bad Request") })
	e.tk.MustExec("recover table t0")
	e.pd.setHook(nil)
	e.tk.MustQuery("show warnings").Check(testkit.Rows())
	require.EqualValues(t, 0, e.requireMember("t0", group))
	require.EqualValues(t, 1, e.nextSlot(group))
	require.Equal(t, origPartIDs, []int64{e.table("t0").Partition.Definitions[0].ID, e.table("t0").Partition.Definitions[1].ID})
	e.tk.MustQuery("select a from t0 order by a").Check(testkit.Rows("1", "2"))

	// FLASHBACK TABLE TO new name while the group is still public.
	e.tk.MustExec("drop table t0")
	e.tk.MustExec("flashback table t0 to t0_fb")
	e.tk.MustQuery("show warnings").Check(testkit.Rows())
	require.EqualValues(t, 0, e.requireMember("t0_fb", group))
	require.EqualValues(t, 1, e.nextSlot(group))
	e.tk.MustQuery("select a from t0_fb order by a").Check(testkit.Rows("1", "2"))
	e.tk.MustGetErrCode("drop affinity table group g", errno.ErrAffinityTableGroupInUse)

	// RECOVER TABLE BY JOB while the group is still public.
	e.tk.MustExec("drop table t0_fb")
	dropJobID := e.lastJob().ID
	e.tk.MustExec(fmt.Sprintf("recover table by job %d", dropJobID))
	e.tk.MustQuery("show warnings").Check(testkit.Rows())
	require.EqualValues(t, 0, e.requireMember("t0_fb", group))
	require.EqualValues(t, 1, e.nextSlot(group))
	e.tk.MustQuery("select a from t0_fb order by a").Check(testkit.Rows("1", "2"))

	// Drop the table and then drop the group. Recovery degrades to a regular
	// HASH-partitioned table with a warning, preserves physical IDs and data,
	// and subsequent TRUNCATE uses ordinary global IDs.
	e.tk.MustExec("drop table t0_fb")
	e.tk.MustExec("drop affinity table group g")
	e.requireNoGroup()

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockRecoverTableCommitErr", "1*return(true)")
	e.tk.MustExec("recover table t0_fb")
	e.tk.MustQuery("show warnings").Check(testkit.Rows(
		"Warning 1105 affinity table group 'g' no longer exists; recovered table 't0_fb' as a regular partitioned table",
	))
	recovered := e.table("t0_fb")
	require.Nil(t, recovered.Affinity)
	require.Equal(t, origPartIDs, []int64{recovered.Partition.Definitions[0].ID, recovered.Partition.Definitions[1].ID})
	e.tk.MustQuery("select a from t0_fb order by a").Check(testkit.Rows("1", "2"))
	e.tk.MustExec("truncate table t0_fb")
	require.Nil(t, e.table("t0_fb").Affinity)
	e.tk.MustExec("alter table t0_fb truncate partition p0")
	e.tk.MustExec("drop table t0_fb")

	// Recreating a group with the same name produces a new GroupID; recovering a
	// table from the old group must still degrade rather than attaching to the new group.
	e.tk.MustExec("set global tidb_enable_affinity_table_group = on")
	e.tk.MustExec("create affinity table group g partitions 2 member_slots = 10")
	oldGroup := e.group("g")
	e.tk.MustExec("create table t1 (a int) affinity table group = g partition by hash (a) partitions 2")
	e.tk.MustExec("insert into t1 values (10), (11)")
	e.tk.MustExec("drop table t1")
	e.tk.MustExec("drop affinity table group g")
	e.tk.MustExec("create affinity table group g partitions 2 member_slots = 10")
	newGroup := e.group("g")
	require.NotEqual(t, oldGroup.ID, newGroup.ID)

	e.tk.MustExec("flashback table t1")
	e.tk.MustQuery("show warnings").Check(testkit.Rows(
		"Warning 1105 affinity table group 'g' no longer exists; recovered table 't1' as a regular partitioned table",
	))
	require.Nil(t, e.table("t1").Affinity)
	require.Zero(t, e.nextSlot(newGroup))
	e.tk.MustQuery("select a from t1 order by a").Check(testkit.Rows("10", "11"))
	e.tk.MustExec("drop affinity table group g")
	e.tk.MustExec("drop table t1")

	// Owner verification: allow mixed allocated slots across partitions (e.g.
	// after partial TRUNCATE PARTITION), reject out-of-range/unallocated slots,
	// and degrade when the group is already in StateDeleteOnly.
	e.tk.MustExec("create affinity table group g_chk partitions 2 member_slots = 10")
	chkGroup := e.group("g_chk")
	e.tk.MustExec("create table ta (a int) affinity table group = g_chk partition by hash (a) partitions 2")
	e.tk.MustExec("create table tb (a int) affinity table group = g_chk partition by hash (a) partitions 2")
	require.EqualValues(t, 2, e.nextSlot(chkGroup))
	e.tk.MustExec("drop table ta")

	var mixOnce sync.Once
	e.onStep(model.ActionRecoverTable, func(job *model.Job) {
		if job.SchemaState != model.StateWriteOnly {
			return
		}
		mixOnce.Do(func() {
			args, err := model.GetRecoverArgs(job)
			require.NoError(t, err)
			// Assign partition 1 to allocated slot 1 while partition 0 stays on slot 0.
			args.RecoverTableInfos()[0].TableInfo.Partition.Definitions[1].ID = chkGroup.StartID + chkGroup.MemberSlots + 1
			job.FillArgs(args)
			_, err = job.Encode(true)
			require.NoError(t, err)
		})
	})
	e.tk.MustExec("recover table ta")
	e.tk.MustQuery("show warnings").Check(testkit.Rows())
	ta := e.table("ta")
	require.Equal(t, chkGroup.ID, ta.Affinity.GroupID)
	require.Equal(t, chkGroup.StartID+chkGroup.MemberSlots+1, ta.Partition.Definitions[1].ID)

	e.tk.MustExec("drop table ta")
	var badOnce sync.Once
	e.onStep(model.ActionRecoverTable, func(job *model.Job) {
		if job.SchemaState != model.StateWriteOnly {
			return
		}
		badOnce.Do(func() {
			args, err := model.GetRecoverArgs(job)
			require.NoError(t, err)
			// Slot 2 has not been allocated yet (nextSlot == 2).
			args.RecoverTableInfos()[0].TableInfo.Partition.Definitions[1].ID = chkGroup.StartID + chkGroup.MemberSlots + 2
			job.FillArgs(args)
			_, err = job.Encode(true)
			require.NoError(t, err)
		})
	})
	require.ErrorContains(t, e.tk.ExecToErr("recover table ta"), "[ddl:8204]")
	require.Equal(t, model.JobStateCancelled, e.lastJob().State)

	// Group in StateDeleteOnly degrades to a regular table with warning.
	e.onStep(model.ActionRecoverTable, func(*model.Job) {})
	require.NoError(t, kv.RunInNewTxn(kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL), e.store, true,
		func(_ context.Context, txn kv.Transaction) error {
			g := *chkGroup
			g.State = model.StateDeleteOnly
			return meta.NewMutator(txn).UpdateAffinityTableGroup(&g)
		}))
	e.tk.MustExec("recover table ta")
	e.tk.MustQuery("show warnings").Check(testkit.Rows(
		"Warning 1105 affinity table group 'g_chk' no longer exists; recovered table 'ta' as a regular partitioned table",
	))
	require.Nil(t, e.table("ta").Affinity)
}

func TestFlashbackDatabaseMemberTables(t *testing.T) {
	e := newTestEnv(t)
	e.enableRecovery()

	for _, cacheSize := range []string{"0", "512MB"} {
		t.Run("schema cache "+cacheSize, func(t *testing.T) {
			e.tk.MustExec("set global tidb_schema_cache_size = " + cacheSize)
			e.tk.MustExec("set global tidb_enable_affinity_table_group = on")
			e.tk.MustExec("create affinity table group g_keep partitions 2 member_slots = 10")
			e.tk.MustExec("create affinity table group g_drop partitions 2 member_slots = 10")
			keepGroup := e.group("g_keep")

			e.tk.MustExec("create database d_rec")
			e.tk.MustExec("create table d_rec.t_keep (a int) affinity table group = g_keep partition by hash (a) partitions 2")
			e.tk.MustExec("create table d_rec.t_drop (a int) affinity table group = g_drop partition by hash (a) partitions 2")
			e.tk.MustExec("create table d_rec.t_plain (a int)")
			e.tk.MustExec("insert into d_rec.t_keep values (1), (2)")
			e.tk.MustExec("insert into d_rec.t_drop values (3), (4)")
			e.tk.MustExec("insert into d_rec.t_plain values (5)")
			keepPartIDs := []int64{
				e.tableInDB("d_rec", "t_keep").Partition.Definitions[0].ID,
				e.tableInDB("d_rec", "t_keep").Partition.Definitions[1].ID,
			}
			dropPartIDs := []int64{
				e.tableInDB("d_rec", "t_drop").Partition.Definitions[0].ID,
				e.tableInDB("d_rec", "t_drop").Partition.Definitions[1].ID,
			}

			e.tk.MustExec("drop database d_rec")
			e.tk.MustExec("drop affinity table group g_drop")
			e.tk.MustExec("set global tidb_enable_affinity_table_group = off")

			e.pd.setHook(func(string) error { return pdError("400 Bad Request") })
			e.tk.MustExec("flashback database d_rec to d_rec_fb")
			e.pd.setHook(nil)
			e.tk.MustQuery("show warnings").Check(testkit.Rows(
				"Warning 1105 affinity table group 'g_drop' no longer exists; recovered table 't_drop' as a regular partitioned table",
			))

			// t_keep remains a member with original physical IDs and no new slot.
			tKeep := e.tableInDB("d_rec_fb", "t_keep")
			require.Equal(t, &model.TableAffinityInfo{Level: "partition_group", GroupID: keepGroup.ID, GroupName: keepGroup.Name.O}, tKeep.Affinity)
			require.Equal(t, keepPartIDs, []int64{tKeep.Partition.Definitions[0].ID, tKeep.Partition.Definitions[1].ID})
			require.EqualValues(t, 1, e.nextSlot(keepGroup))
			e.tk.MustQuery("select a from d_rec_fb.t_keep order by a").Check(testkit.Rows("1", "2"))
			e.tk.MustGetErrCode("drop affinity table group g_keep", errno.ErrAffinityTableGroupInUse)

			// t_drop degraded to a regular HASH-partitioned table with intact IDs and data.
			tDrop := e.tableInDB("d_rec_fb", "t_drop")
			require.Nil(t, tDrop.Affinity)
			require.Equal(t, dropPartIDs, []int64{tDrop.Partition.Definitions[0].ID, tDrop.Partition.Definitions[1].ID})
			e.tk.MustQuery("select a from d_rec_fb.t_drop order by a").Check(testkit.Rows("3", "4"))
			e.tk.MustExec("truncate table d_rec_fb.t_drop")
			e.tk.MustQuery("select a from d_rec_fb.t_plain").Check(testkit.Rows("5"))

			e.tk.MustExec("drop database d_rec_fb")
			e.tk.MustExec("drop affinity table group g_keep")
		})
	}

	// Bounded warning when many member tables degrade in one FLASHBACK DATABASE.
	e.tk.MustExec("set global tidb_enable_affinity_table_group = on")
	e.tk.MustExec("create affinity table group g_many partitions 2 member_slots = 20")
	e.tk.MustExec("create database d_many")
	for i := range 12 {
		e.tk.MustExec(fmt.Sprintf("create table d_many.m%02d (a int) affinity table group = g_many partition by hash (a) partitions 2", i))
	}
	e.tk.MustExec("drop database d_many")
	e.tk.MustExec("drop affinity table group g_many")
	e.tk.MustExec("flashback database d_many")
	rows := e.tk.MustQuery("show warnings").Rows()
	require.Len(t, rows, 1)
	require.Equal(t, "Warning", rows[0][0])
	msg := rows[0][2].(string)
	require.Contains(t, msg, "recovered 12 tables (")
	require.Contains(t, msg, "and 2 more")
	for i := range 12 {
		require.Nil(t, e.tableInDB("d_many", fmt.Sprintf("m%02d", i)).Affinity)
	}
	e.tk.MustExec("drop database d_many")
}

func TestRecoverAndDropGroupConcurrency(t *testing.T) {
	e := newTestEnv(t)
	e.enableRecovery()
	runDuring := func(tp model.ActionType, sql, during string) (err, duringErr error, duringWarnings [][]any) {
		duringTK := testkit.NewTestKit(t, e.store)
		duringTK.MustExec("use test")
		pollTK := testkit.NewTestKit(t, e.store)
		var once sync.Once
		done := make(chan error, 1)
		defer e.onStep(tp, func(*model.Job) {})
		e.onStep(tp, func(*model.Job) {
			once.Do(func() {
				go func() {
					done <- duringTK.ExecToErr(during)
				}()
				assert.Eventually(t, func() bool {
					rs, qErr := pollTK.Exec("select count(*) from mysql.tidb_ddl_job")
					if qErr != nil {
						return false
					}
					defer func() { _ = rs.Close() }()
					chk := rs.NewChunk(nil)
					if qErr = rs.Next(context.Background(), chk); qErr != nil || chk.NumRows() == 0 {
						return false
					}
					return chk.GetRow(0).GetInt64(0) == 2
				}, 10*time.Second, 10*time.Millisecond)
			})
		})
		err = e.tk.ExecToErr(sql)
		if err != nil {
			return err, nil, nil
		}
		select {
		case duringErr = <-done:
		case <-time.After(30 * time.Second):
			duringErr = fmt.Errorf("timed out waiting for concurrent DDL: %s", during)
		}
		if duringErr == nil {
			duringWarnings = duringTK.MustQuery("show warnings").Rows()
		}
		return err, duringErr, duringWarnings
	}

	// 1. RECOVER TABLE runs first; concurrent DROP GROUP waits and then sees active member.
	e.tk.MustExec("create affinity table group g partitions 2 member_slots = 10")
	group := e.group("g")
	e.tk.MustExec("create table t (a int) affinity table group = g partition by hash (a) partitions 2")
	e.tk.MustExec("insert into t values (1)")
	e.tk.MustExec("drop table t")
	err, duringErr, _ := runDuring(model.ActionRecoverTable, "recover table t", "drop affinity table group g")
	require.NoError(t, err)
	require.ErrorContains(t, duringErr, "[ddl:8285]")
	require.EqualValues(t, 0, e.requireMember("t", group))

	// 2. DROP GROUP runs first; concurrent RECOVER TABLE waits and then degrades with warning.
	e.tk.MustExec("drop table t")
	err, duringErr, warnings := runDuring(model.ActionDropAffinityTableGroup, "drop affinity table group g", "recover table t")
	require.NoError(t, err)
	require.NoError(t, duringErr)
	require.Len(t, warnings, 1)
	require.Contains(t, warnings[0][2].(string), "recovered table 't' as a regular partitioned table")
	require.Nil(t, e.table("t").Affinity)
	e.tk.MustQuery("select a from t").Check(testkit.Rows("1"))
	e.tk.MustExec("drop table t")

	// 3. FLASHBACK DATABASE runs first; concurrent DROP GROUP waits and then sees active member.
	e.tk.MustExec("create affinity table group g2 partitions 2 member_slots = 10")
	group2 := e.group("g2")
	e.tk.MustExec("create database d_conc")
	e.tk.MustExec("create table d_conc.tm (a int) affinity table group = g2 partition by hash (a) partitions 2")
	e.tk.MustExec("insert into d_conc.tm values (42)")
	e.tk.MustExec("drop database d_conc")
	err, duringErr, _ = runDuring(model.ActionRecoverSchema, "flashback database d_conc", "drop affinity table group g2")
	require.NoError(t, err)
	require.ErrorContains(t, duringErr, "[ddl:8285]")
	require.Equal(t, group2.ID, e.tableInDB("d_conc", "tm").Affinity.GroupID)

	// 4. DROP GROUP runs first; concurrent FLASHBACK DATABASE waits and then degrades with warning.
	e.tk.MustExec("drop database d_conc")
	err, duringErr, warnings = runDuring(model.ActionDropAffinityTableGroup, "drop affinity table group g2", "flashback database d_conc")
	require.NoError(t, err)
	require.NoError(t, duringErr)
	require.Len(t, warnings, 1)
	require.Contains(t, warnings[0][2].(string), "recovered table 'tm' as a regular partitioned table")
	require.Nil(t, e.tableInDB("d_conc", "tm").Affinity)
	e.tk.MustQuery("select a from d_conc.tm").Check(testkit.Rows("42"))
	e.tk.MustExec("drop database d_conc")
}
