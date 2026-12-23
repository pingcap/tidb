package ddl_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/ddl"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	tikvutil "github.com/tikv/client-go/v2/util"
	pd "github.com/tikv/pd/client"
	pdhttp "github.com/tikv/pd/client/http"
)

func TestCreateTableGroupMeta(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	atomic.StoreUint32(&ddl.EnableSplitTableRegion, 1)

	tk.MustExec("use test")
	tk.MustExec("create database if not exists test2")
	tk.MustExec("create table t1 (a int)")
	tk.MustExec("create table t2 (a int)")
	tk.MustExec("create tablegroup tg2 tables t1, t2")
	tgInfo, ok := domain.GetDomain(tk.Session()).InfoSchema().TableGroupByName(pmodel.NewCIStr("tg2"))
	require.True(t, ok)
	require.True(t, tgInfo.ID > 0)
	require.NotNil(t, tgInfo)
	require.Equal(t, "tg2", tgInfo.Name.String())
	require.Equal(t, 2, len(tgInfo.Tables))
	require.Equal(t, model.TableName{DB: "test", Table: "t1"}, tgInfo.Tables[0])
	require.Equal(t, model.TableName{DB: "test", Table: "t2"}, tgInfo.Tables[1])
	require.Equal(t, 1, len(tgInfo.AffinityGroups))
	require.Equal(t, 2, len(tgInfo.AffinityGroups[0].Tables))
	require.Equal(t, model.TableName{DB: "test", Table: "t1"}, tgInfo.AffinityGroups[0].Tables[0].TableName)
	require.Equal(t, model.TableName{DB: "test", Table: "t2"}, tgInfo.AffinityGroups[0].Tables[1].TableName)
	require.True(t, tgInfo.AffinityGroups[0].Tables[0].PhysicalTableID > 0)
	require.True(t, tgInfo.AffinityGroups[0].Tables[1].PhysicalTableID > 0)

	// Test for show create tablegroup
	err := tk.QueryToErr("show create tablegroup tg0")
	require.NotNil(t, err)
	require.Equal(t, "[schema:8281]Unknown tablegroup 'tg0'", err.Error())
	tk.MustQuery("show create tablegroup tg2").Check(testkit.RowsWithSep("|", "tg2|CREATE TABLEGROUP `tg2` TABLES `test`.`t1`, `test`.`t2`"))

	// Test for alter tablegroup
	tk.MustExec("alter tablegroup tg2 drop tables t1")
	tgInfo, ok = domain.GetDomain(tk.Session()).InfoSchema().TableGroupByName(pmodel.NewCIStr("tg2"))
	require.True(t, ok)
	require.True(t, tgInfo.ID > 0)
	require.NotNil(t, tgInfo)
	require.Equal(t, "tg2", tgInfo.Name.String())
	require.Equal(t, 1, len(tgInfo.Tables))
	require.Equal(t, model.TableName{DB: "test", Table: "t2"}, tgInfo.Tables[0])
	require.Equal(t, 1, len(tgInfo.AffinityGroups))
	require.Equal(t, 1, len(tgInfo.AffinityGroups[0].Tables))
	require.Equal(t, model.TableName{DB: "test", Table: "t2"}, tgInfo.Tables[0])
	require.Equal(t, 1, len(tgInfo.AffinityGroups))
	require.Equal(t, 1, len(tgInfo.AffinityGroups[0].Tables))
	require.Equal(t, model.TableName{DB: "test", Table: "t2"}, tgInfo.AffinityGroups[0].Tables[0].TableName)
	require.True(t, tgInfo.AffinityGroups[0].Tables[0].PhysicalTableID > 0)

	tk.MustQuery("show create tablegroup tg2").Check(testkit.RowsWithSep("|", "tg2|CREATE TABLEGROUP `tg2` TABLES `test`.`t2`"))
	tk.MustGetErrMsg("alter tablegroup tg2 drop tables t1", "[schema:1146]Table 'test.t1' doesn't exist")
	tk.MustGetErrMsg("alter tablegroup tg2 drop tables t2", "drop all tables from tablegroup is not allowed, try drop tablegroup instead")
	tk.MustGetErrMsg("alter tablegroup tg2 add tables t3", "[schema:1146]Table 'test.t3' doesn't exist")
	tk.MustGetErrMsg("alter tablegroup tg2 add tables t2", "[schema:1050]Table 'test.t2' already exists")
	tk.MustExec("create table test2.t4 (a int)")
	tk.MustExec("create table t5 (a int)")
	tk.MustExec("alter tablegroup tg2 add tables test2.t4, t5")
	tk.MustQuery("show create tablegroup tg2").Check(testkit.RowsWithSep("|", "tg2|CREATE TABLEGROUP `tg2` TABLES `test`.`t2`, `test2`.`t4`, `test`.`t5`"))

	tk.MustExec("create table t3 (a int)")
	tk.MustExec("create tablegroup tg tables t3")
	tk.MustQuery("show create tablegroup tg").Check(testkit.RowsWithSep("|", "tg|CREATE TABLEGROUP `tg` TABLES `test`.`t3`"))
	tk.MustQuery("show tablegroups").Check(testkit.Rows("tg", "tg2"))
	//
	tk.MustQuery("select * from information_schema.tablegroups").Check(testkit.Rows(
		"test t3 <nil> tg _tidb_tg_tg",
		"test t2 <nil> tg2 _tidb_tg_tg2",
		"test2 t4 <nil> tg2 _tidb_tg_tg2",
		"test t5 <nil> tg2 _tidb_tg_tg2"))
	tk.MustQuery("select * from information_schema.tablegroup_status").Check(testkit.Rows(
		"_tidb_tg_tg tg <nil> <nil> <nil> <nil> <nil> <nil> <nil>",
		"_tidb_tg_tg2 tg2 <nil> <nil> <nil> <nil> <nil> <nil> <nil>"))

	// test for truncate table
	tgInfo, ok = domain.GetDomain(tk.Session()).InfoSchema().TableGroupByName(pmodel.NewCIStr("tg"))
	require.True(t, ok)
	require.True(t, tgInfo.ID > 0)
	require.NotNil(t, tgInfo)
	oldAffinityGroups := tgInfo.AffinityGroups
	tk.MustExec("truncate table t3")
	tgInfo, ok = domain.GetDomain(tk.Session()).InfoSchema().TableGroupByName(pmodel.NewCIStr("tg"))
	require.True(t, ok)
	require.True(t, tgInfo.ID > 0)
	require.NotNil(t, tgInfo)
	newAffinityGroups := tgInfo.AffinityGroups
	require.NotEqual(t, oldAffinityGroups, newAffinityGroups)
	tgInfo, ok = domain.GetDomain(tk.Session()).InfoSchema().TableGroupByTableName(model.TableName{DB: "test", Table: "t3"})
	require.True(t, ok)
	require.True(t, tgInfo.ID > 0)
	require.NotNil(t, tgInfo)

	tk.MustExec("drop table t3")
	tk.MustQuery("show create tablegroup tg").Check(testkit.RowsWithSep("|", "tg|CREATE TABLEGROUP `tg`")) // should no table exists.
	tgInfo, ok = domain.GetDomain(tk.Session()).InfoSchema().TableGroupByName(pmodel.NewCIStr("tg"))
	require.True(t, ok)
	require.True(t, tgInfo.ID > 0)
	require.NotNil(t, tgInfo)
	require.Equal(t, "tg", tgInfo.Name.String())
	require.Equal(t, 0, len(tgInfo.Tables))
	require.Equal(t, 1, len(tgInfo.AffinityGroups))
	require.Equal(t, 0, len(tgInfo.AffinityGroups[0].Tables))

	tk.MustExec("drop tablegroup tg")
	tgInfo, ok = domain.GetDomain(tk.Session()).InfoSchema().TableGroupByName(pmodel.NewCIStr("tg"))
	require.False(t, ok)
	require.Nil(t, tgInfo)

	tk.MustExec("drop tablegroup tg2")
	tgInfo, ok = domain.GetDomain(tk.Session()).InfoSchema().TableGroupByName(pmodel.NewCIStr("tg2"))
	require.False(t, ok)
	require.Nil(t, tgInfo)

	// Test for partition tablegroup
	tk.MustExec("drop table if exists t1,t2,t3")
	tk.MustExec("drop tablegroup if exists tg")
	tk.MustExec("create table t1 (a int key) partition by hash(a) partitions 5")
	tk.MustExec("create table t2 (a int key) partition by hash(a) partitions 5")
	tk.MustExec("create table t3 (a int key) partition by hash(a) partitions 5")
	tk.MustExec("create tablegroup tg tables t1, t2, t3")
	tk.MustQuery("show create tablegroup tg").Check(testkit.RowsWithSep("|", "tg|CREATE TABLEGROUP `tg` TABLES `test`.`t1`, `test`.`t2`, `test`.`t3`"))
	tk.MustQuery("select * from information_schema.tablegroups where tablegroup='tg'").Check(testkit.Rows(
		"test t1 p0 tg _tidb_ptg_tg_p0",
		"test t2 p0 tg _tidb_ptg_tg_p0",
		"test t3 p0 tg _tidb_ptg_tg_p0",
		"test t1 p1 tg _tidb_ptg_tg_p1",
		"test t2 p1 tg _tidb_ptg_tg_p1",
		"test t3 p1 tg _tidb_ptg_tg_p1",
		"test t1 p2 tg _tidb_ptg_tg_p2",
		"test t2 p2 tg _tidb_ptg_tg_p2",
		"test t3 p2 tg _tidb_ptg_tg_p2",
		"test t1 p3 tg _tidb_ptg_tg_p3",
		"test t2 p3 tg _tidb_ptg_tg_p3",
		"test t3 p3 tg _tidb_ptg_tg_p3",
		"test t1 p4 tg _tidb_ptg_tg_p4",
		"test t2 p4 tg _tidb_ptg_tg_p4",
		"test t3 p4 tg _tidb_ptg_tg_p4",
	))
	tk.MustQuery("select * from information_schema.tablegroup_status where tablegroup='tg'").Check(testkit.Rows(
		"_tidb_ptg_tg_p0 tg <nil> <nil> <nil> <nil> <nil> <nil> <nil>",
		"_tidb_ptg_tg_p1 tg <nil> <nil> <nil> <nil> <nil> <nil> <nil>",
		"_tidb_ptg_tg_p2 tg <nil> <nil> <nil> <nil> <nil> <nil> <nil>",
		"_tidb_ptg_tg_p3 tg <nil> <nil> <nil> <nil> <nil> <nil> <nil>",
		"_tidb_ptg_tg_p4 tg <nil> <nil> <nil> <nil> <nil> <nil> <nil>",
	))
	tgInfo, ok = domain.GetDomain(tk.Session()).InfoSchema().TableGroupByName(pmodel.NewCIStr("tg"))
	require.True(t, ok)
	require.True(t, tgInfo.ID > 0)
	require.NotNil(t, tgInfo)
	require.Equal(t, "tg", tgInfo.Name.String())
	require.Equal(t, 3, len(tgInfo.Tables))
	require.Equal(t, model.TableName{DB: "test", Table: "t1"}, tgInfo.Tables[0])
	require.Equal(t, model.TableName{DB: "test", Table: "t2"}, tgInfo.Tables[1])
	require.Equal(t, model.TableName{DB: "test", Table: "t3"}, tgInfo.Tables[2])
	require.Equal(t, 5, len(tgInfo.AffinityGroups))
	for i := 0; i < 5; i++ {
		require.Equal(t, fmt.Sprintf("_tidb_ptg_%v_p%v", tgInfo.Name.L, i), tgInfo.AffinityGroups[i].Name)
		require.Equal(t, 3, len(tgInfo.AffinityGroups[i].Tables))
		require.Equal(t, model.TableName{DB: "test", Table: "t1"}, tgInfo.AffinityGroups[i].Tables[0].TableName)
		require.Equal(t, model.TableName{DB: "test", Table: "t2"}, tgInfo.AffinityGroups[i].Tables[1].TableName)
		require.Equal(t, model.TableName{DB: "test", Table: "t3"}, tgInfo.AffinityGroups[i].Tables[2].TableName)
		partition := fmt.Sprintf("p%v", i)
		require.Equal(t, partition, tgInfo.AffinityGroups[i].Tables[0].PartitionName)
		require.Equal(t, partition, tgInfo.AffinityGroups[i].Tables[1].PartitionName)
		require.Equal(t, partition, tgInfo.AffinityGroups[i].Tables[2].PartitionName)
	}

	tk.MustExec("alter tablegroup tg drop tables t2")
	tk.MustQuery("show create tablegroup tg").Check(testkit.RowsWithSep("|", "tg|CREATE TABLEGROUP `tg` TABLES `test`.`t1`, `test`.`t3`"))
	tgInfo, ok = domain.GetDomain(tk.Session()).InfoSchema().TableGroupByName(pmodel.NewCIStr("tg"))
	require.True(t, ok)
	require.True(t, tgInfo.ID > 0)
	require.NotNil(t, tgInfo)
	require.Equal(t, 2, len(tgInfo.Tables))
	require.Equal(t, model.TableName{DB: "test", Table: "t1"}, tgInfo.Tables[0])
	require.Equal(t, model.TableName{DB: "test", Table: "t3"}, tgInfo.Tables[1])
	require.Equal(t, 5, len(tgInfo.AffinityGroups))
	for i := 0; i < 5; i++ {
		require.Equal(t, fmt.Sprintf("_tidb_ptg_%v_p%v", tgInfo.Name.L, i), tgInfo.AffinityGroups[i].Name)
		require.Equal(t, 2, len(tgInfo.AffinityGroups[i].Tables))
		require.Equal(t, model.TableName{DB: "test", Table: "t1"}, tgInfo.AffinityGroups[i].Tables[0].TableName)
		require.Equal(t, model.TableName{DB: "test", Table: "t3"}, tgInfo.AffinityGroups[i].Tables[1].TableName)
		partition := fmt.Sprintf("p%v", i)
		require.Equal(t, partition, tgInfo.AffinityGroups[i].Tables[0].PartitionName)
		require.Equal(t, partition, tgInfo.AffinityGroups[i].Tables[1].PartitionName)
	}
	tk.MustQuery("select * from information_schema.tablegroups where tablegroup='tg'").Check(testkit.Rows(
		"test t1 p0 tg _tidb_ptg_tg_p0",
		"test t3 p0 tg _tidb_ptg_tg_p0",
		"test t1 p1 tg _tidb_ptg_tg_p1",
		"test t3 p1 tg _tidb_ptg_tg_p1",
		"test t1 p2 tg _tidb_ptg_tg_p2",
		"test t3 p2 tg _tidb_ptg_tg_p2",
		"test t1 p3 tg _tidb_ptg_tg_p3",
		"test t3 p3 tg _tidb_ptg_tg_p3",
		"test t1 p4 tg _tidb_ptg_tg_p4",
		"test t3 p4 tg _tidb_ptg_tg_p4",
	))
	tk.MustExec("alter tablegroup tg add tables t2")
	tk.MustQuery("select * from information_schema.tablegroups where tablegroup='tg'").Check(testkit.Rows(
		"test t1 p0 tg _tidb_ptg_tg_p0",
		"test t3 p0 tg _tidb_ptg_tg_p0",
		"test t2 p0 tg _tidb_ptg_tg_p0",
		"test t1 p1 tg _tidb_ptg_tg_p1",
		"test t3 p1 tg _tidb_ptg_tg_p1",
		"test t2 p1 tg _tidb_ptg_tg_p1",
		"test t1 p2 tg _tidb_ptg_tg_p2",
		"test t3 p2 tg _tidb_ptg_tg_p2",
		"test t2 p2 tg _tidb_ptg_tg_p2",
		"test t1 p3 tg _tidb_ptg_tg_p3",
		"test t3 p3 tg _tidb_ptg_tg_p3",
		"test t2 p3 tg _tidb_ptg_tg_p3",
		"test t1 p4 tg _tidb_ptg_tg_p4",
		"test t3 p4 tg _tidb_ptg_tg_p4",
		"test t2 p4 tg _tidb_ptg_tg_p4",
	))

	// test for truncate table
	tgInfo, ok = domain.GetDomain(tk.Session()).InfoSchema().TableGroupByName(pmodel.NewCIStr("tg"))
	require.True(t, ok)
	require.True(t, tgInfo.ID > 0)
	require.NotNil(t, tgInfo)
	oldAffinityGroups = tgInfo.AffinityGroups
	require.Equal(t, 5, len(oldAffinityGroups))
	tk.MustExec("truncate table t3")
	tgInfo, ok = domain.GetDomain(tk.Session()).InfoSchema().TableGroupByName(pmodel.NewCIStr("tg"))
	require.True(t, ok)
	require.True(t, tgInfo.ID > 0)
	require.NotNil(t, tgInfo)
	newAffinityGroups = tgInfo.AffinityGroups
	require.Equal(t, 5, len(newAffinityGroups))
	require.NotEqual(t, oldAffinityGroups, newAffinityGroups)
	for i := 0; i < len(oldAffinityGroups); i++ {
		require.NotEqual(t, oldAffinityGroups[i], newAffinityGroups[i])
	}

	// test for truncate partition
	tgInfo, ok = domain.GetDomain(tk.Session()).InfoSchema().TableGroupByName(pmodel.NewCIStr("tg"))
	require.True(t, ok)
	require.True(t, tgInfo.ID > 0)
	require.NotNil(t, tgInfo)
	oldAffinityGroups = tgInfo.AffinityGroups
	require.Equal(t, 5, len(oldAffinityGroups))
	tk.MustExec(`alter table t3 truncate partition p1, p4`)
	tgInfo, ok = domain.GetDomain(tk.Session()).InfoSchema().TableGroupByName(pmodel.NewCIStr("tg"))
	require.True(t, ok)
	require.True(t, tgInfo.ID > 0)
	require.NotNil(t, tgInfo)
	newAffinityGroups = tgInfo.AffinityGroups
	require.Equal(t, 5, len(newAffinityGroups))
	require.NotEqual(t, oldAffinityGroups, newAffinityGroups)
	for i := 0; i < len(oldAffinityGroups); i++ {
		if i == 1 || i == 4 {
			require.NotEqual(t, oldAffinityGroups[i], newAffinityGroups[i])
		} else {
			require.Equal(t, oldAffinityGroups[i], newAffinityGroups[i])
		}
	}

	tk.MustExec("drop database test")
	tk.MustQuery("select * from information_schema.tablegroups where tablegroup='tg'").Check(testkit.Rows(
		"<nil> <nil> <nil> tg _tidb_ptg_tg_p0",
		"<nil> <nil> <nil> tg _tidb_ptg_tg_p1",
		"<nil> <nil> <nil> tg _tidb_ptg_tg_p2",
		"<nil> <nil> <nil> tg _tidb_ptg_tg_p3",
		"<nil> <nil> <nil> tg _tidb_ptg_tg_p4",
	))
}

func TestCreateTableGroupError(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	testcases := []struct {
		sql string
		err string
	}{
		{"use test", ""},
		{"create table t1 (a int)", ""},
		{"create tablegroup tg tables t1, t1", "[schema:8284]Duplicate table name 'test.t1'"},
		{"create tablegroup tg tables t1, test2.t2", "[schema:1146]Table 'test2.t2' doesn't exist"},
		{"create table t2 (a int)", ""},
		{"create tablegroup tg tables t1, t2", ""},
		{"create tablegroup tg tables t1", "[schema:8280]Tablegroup 'tg' already exists"},
		{"create tablegroup tg1 tables t2", "[schema:8282]Tablegroup not supported, reason: table t2 aleady in tablegroup tg"},
		{"create table t3 (a int key) partition by hash(a) partitions 3", ""},
		{"create table t4 (a int key) partition by hash(a) partitions 2", ""},
		{"create tablegroup tg3 tables t3, t4", "[schema:8283]Tablegroup partitions count not match"},
		{"create tablegroup tg3 tables t3", ""},
		{"alter tablegroup tg3 add tables t4", "[schema:8283]Tablegroup partitions count not match"},
		{"alter tablegroup tg3 add tables t3", "[schema:1050]Table 'test.t3' already exists"},
		{"create table t5 (a int key) partition by hash(a) partitions 3", ""},
		{"alter tablegroup tg3 add tables t5, t5", "[schema:8284]Duplicate table name 'test.t5'"},
	}
	for _, ca := range testcases {
		if ca.err == "" {
			tk.MustExec(ca.sql)
		} else {
			err := tk.ExecToErr(ca.sql)
			require.EqualError(t, err, ca.err, ca.sql)
		}
	}
}

func TestBuildTableGroupAffinityRangesWithKeyspaceCodec(t *testing.T) {
	codecV2, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Id:   1,
		Name: "test_keyspace",
	})
	require.NoError(t, err)

	expectedStart, expectedEnd := codecV2.EncodeRegionRange(
		tablecodec.EncodeTablePrefix(42),
		tablecodec.EncodeTablePrefix(43),
	)
	expectedRange := pdhttp.AffinityGroupKeyRange{
		StartKey: expectedStart,
		EndKey:   expectedEnd,
	}

	_, groups := ddl.BuildTableGroupAffinityGroupsForTest(codecV2, "tg", [][]model.PhysicalTableInfo{{
		{
			TableName:       model.TableName{DB: "test", Table: "t"},
			PhysicalTableID: 42,
		},
	}})
	require.Equal(t, []pdhttp.AffinityGroupKeyRange{expectedRange}, groups["_tidb_tg_tg"])

	tgInfo := &model.TableGroupInfo{
		AffinityGroups: []model.AffinityGroupInfo{{
			Name: "_tidb_tg_tg",
			Tables: []model.PhysicalTableInfo{{
				TableName:       model.TableName{DB: "test", Table: "t"},
				PhysicalTableID: 42,
			}},
		}},
	}
	groupsToRemove := ddl.BuildTableGroupAffinityGroupsToRemoveForTest(codecV2, tgInfo, []model.TableName{{DB: "test", Table: "t"}})
	require.Equal(t, []pdhttp.AffinityGroupKeyRange{expectedRange}, groupsToRemove["_tidb_tg_tg"])
}

func TestDropTableGroupCancelsOnPDError(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table drop_member (id int primary key)")
	tk.MustExec("insert into drop_member values (1)")
	tk.MustExec("create tablegroup drop_group tables drop_member")
	group, ok := dom.InfoSchema().TableGroupByName(pmodel.NewCIStr("drop_group"))
	require.True(t, ok)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "deletion unavailable", http.StatusServiceUnavailable)
	}))
	sd := pd.NewMockPDServiceDiscovery([]string{server.URL}, nil)
	require.NoError(t, sd.Init())
	client := pdhttp.NewClientWithServiceDiscovery("tablegroup-drop-test", sd)
	_, err := infosync.GlobalInfoSyncerInit(context.Background(), dom.DDL().GetID(), dom.ServerID, nil, nil, nil, client, keyspace.CodecV1, true, dom.InfoCache())
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := infosync.GlobalInfoSyncerInit(context.Background(), dom.DDL().GetID(), dom.ServerID, nil, nil, nil, nil, keyspace.CodecV1, true, dom.InfoCache())
		require.NoError(t, err)
		client.Close()
		sd.Close()
		server.Close()
	})

	require.Error(t, tk.ExecToErr("drop tablegroup drop_group"))
	persisted, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetTableGroup(group.ID)
	require.NoError(t, err)
	require.NotNil(t, persisted)
	tk.MustQuery("select * from drop_member").Check(testkit.Rows("1"))
}

func TestTableGroupRenameTableAndDrop(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("create database if not exists tg_ren_db1")
	tk.MustExec("create database if not exists tg_ren_db2")
	tk.MustExec("use tg_ren_db1")
	tk.MustExec("create table d1 (id int primary key)")
	tk.MustExec("create table d2 (id int primary key)")
	tk.MustExec("create table s1 (id int primary key)")
	tk.MustExec("create tablegroup tg_d tables tg_ren_db1.d1, tg_ren_db1.d2")
	tk.MustExec("create tablegroup tg_s tables tg_ren_db1.s1")

	// Single RENAME TABLE updates TableGroupInfo and INFORMATION_SCHEMA.TABLEGROUPS.
	tk.MustExec("rename table d1 to d1_ren")
	tk.MustQuery("select table_schema, table_name, tablegroup from information_schema.tablegroups where tablegroup='tg_d' order by table_name").Check(testkit.Rows(
		"tg_ren_db1 d1_ren tg_d",
		"tg_ren_db1 d2 tg_d",
	))
	tk.MustQuery("show create tablegroup tg_d").Check(testkit.RowsWithSep("|", "tg_d|CREATE TABLEGROUP `tg_d` TABLES `tg_ren_db1`.`d1_ren`, `tg_ren_db1`.`d2`"))

	// ALTER TABLE ... RENAME TO and cross-DB rename also update TableGroupInfo.
	tk.MustExec("alter table d1_ren rename to tg_ren_db2.d1_moved")
	tk.MustQuery("select table_schema, table_name, tablegroup from information_schema.tablegroups where tablegroup='tg_d' order by table_schema, table_name").Check(testkit.Rows(
		"tg_ren_db1 d2 tg_d",
		"tg_ren_db2 d1_moved tg_d",
	))

	// Multi-table swap across two different tablegroups keeps both mappings consistent.
	tk.MustExec("rename table tg_ren_db1.d2 to tg_ren_db1.tmp_swap, tg_ren_db1.s1 to tg_ren_db1.d2, tg_ren_db1.tmp_swap to tg_ren_db1.s1")
	tk.MustQuery("select table_schema, table_name, tablegroup from information_schema.tablegroups where tablegroup in ('tg_d', 'tg_s') order by tablegroup, table_schema, table_name").Check(testkit.Rows(
		"tg_ren_db1 s1 tg_d",
		"tg_ren_db2 d1_moved tg_d",
		"tg_ren_db1 d2 tg_s",
	))
	tgD, ok := dom.InfoSchema().TableGroupByTableName(model.TableName{DB: "tg_ren_db1", Table: "s1"})
	require.True(t, ok)
	require.Equal(t, "tg_d", tgD.Name.L)
	tgS, ok := dom.InfoSchema().TableGroupByTableName(model.TableName{DB: "tg_ren_db1", Table: "d2"})
	require.True(t, ok)
	require.Equal(t, "tg_s", tgS.Name.L)

	// Dropping the renamed member tables leaves zero ghost entries.
	tk.MustExec("drop table tg_ren_db2.d1_moved")
	tk.MustExec("drop table tg_ren_db1.s1")
	tk.MustQuery("select table_schema, table_name, tablegroup from information_schema.tablegroups where tablegroup='tg_d'").Check(testkit.Rows(
		"<nil> <nil> tg_d",
	))
}

func TestTableGroupPartitionDDLRejected(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("create table np_tg (id int primary key)")
	tk.MustExec("create tablegroup tg_np tables np_tg")
	tk.MustExec("create table h1 (id int primary key) partition by hash(id) partitions 4")
	tk.MustExec("create table h2 (id int primary key) partition by hash(id) partitions 4")
	tk.MustExec("create tablegroup tg_h tables h1, h2")

	tk.MustExec("create table r1 (id int primary key) partition by range(id) (partition p0 values less than (10), partition p1 values less than (20))")
	tk.MustExec("create table r2 (id int primary key) partition by range(id) (partition p0 values less than (10), partition p1 values less than (20))")
	tk.MustExec("create table r_ex (id int primary key)")
	tk.MustExec("create tablegroup tg_r tables r1, r2")

	// Standalone partitioned table for verifying standard partition DDL still works.
	tk.MustExec("create table r_plain (id int primary key) partition by range(id) (partition p0 values less than (10), partition p1 values less than (20))")
	tk.MustExec("create table r_plain_ex (id int primary key)")

	tk.MustGetErrCode("alter table np_tg partition by hash(id) partitions 2", errno.ErrTableGroupNotSupported)
	tk.MustGetErrCode("alter table h1 coalesce partition 2", errno.ErrTableGroupNotSupported)
	tk.MustGetErrCode("alter table h1 add partition partitions 2", errno.ErrTableGroupNotSupported)
	tk.MustGetErrCode("alter table h1 remove partitioning", errno.ErrTableGroupNotSupported)
	tk.MustGetErrCode("alter table r1 add partition (partition p2 values less than (30))", errno.ErrTableGroupNotSupported)
	tk.MustGetErrCode("alter table r1 drop partition p0", errno.ErrTableGroupNotSupported)
	tk.MustGetErrCode("alter table r1 reorganize partition p1 into (partition p1a values less than (15), partition p1b values less than (20))", errno.ErrTableGroupNotSupported)
	tk.MustGetErrCode("alter table r1 exchange partition p1 with table r_ex", errno.ErrTableGroupNotSupported)
	// Non-partitioned table in a tablegroup cannot be exchanged into a standalone partitioned table either.
	tk.MustGetErrCode("alter table r_plain exchange partition p1 with table np_tg", errno.ErrTableGroupNotSupported)

	// Verify tablegroup partition metadata remained untouched.
	tk.MustQuery("select count(*) from information_schema.tablegroups where tablegroup='tg_h'").Check(testkit.Rows("8"))
	tk.MustQuery("select count(*) from information_schema.tablegroups where tablegroup='tg_r'").Check(testkit.Rows("4"))

	// Standard non-tablegroup partitioned table operations remain unaffected.
	tk.MustExec("alter table r_plain add partition (partition p2 values less than (30))")
	tk.MustExec("alter table r_plain drop partition p0")
	tk.MustExec("alter table r_plain exchange partition p1 with table r_plain_ex")
}

func TestTableGroupStaticRaftGroupPDErrorFailClosed(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("create database if not exists tg_static_db")
	tk.MustExec("use tg_static_db")
	tk.MustExec("create table t1 (id int primary key)")
	tk.MustExec("create table t2 (id int primary key)")
	tk.MustExec("insert into t1 values (1)")
	tk.MustExec("insert into t2 values (2)")
	tk.MustExec("create tablegroup tg_static tables tg_static_db.t1, tg_static_db.t2")

	tk.MustExec("create table pt1 (id int primary key) partition by range(id) (partition p0 values less than (10), partition p1 values less than (20))")
	tk.MustExec("create table pt2 (id int primary key) partition by range(id) (partition p0 values less than (10), partition p1 values less than (20))")
	tk.MustExec("insert into pt1 values (1), (11)")
	tk.MustExec("create tablegroup tg_static_p tables tg_static_db.pt1, tg_static_db.pt2")

	tgStatic, ok := dom.InfoSchema().TableGroupByName(pmodel.NewCIStr("tg_static"))
	require.True(t, ok)
	origT1ID := tgStatic.AffinityGroups[0].Tables[0].PhysicalTableID
	tgStaticP, ok := dom.InfoSchema().TableGroupByName(pmodel.NewCIStr("tg_static_p"))
	require.True(t, ok)
	origP0ID := tgStaticP.AffinityGroups[0].Tables[0].PhysicalTableID

	// Simulate PD rejecting affinity key-range mutations for a stable static RaftGroup,
	// while allowing non-affinity PD HTTP endpoints (label/placement rules) to succeed so
	// every case exercises the TableGroup affinity path directly.
	var affinityPatchHits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "affinity-groups") {
			affinityPatchHits.Add(1)
			http.Error(w, `[PD:affinity:ErrAffinityGroupContent]invalid affinity group content, static RaftGroup key ranges are immutable`, http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "region-label/rules") {
			_, _ = w.Write([]byte("[]"))
			return
		}
		_, _ = w.Write([]byte("{}"))
	}))
	sd := pd.NewMockPDServiceDiscovery([]string{server.URL}, nil)
	require.NoError(t, sd.Init())
	client := pdhttp.NewClientWithServiceDiscovery("tablegroup-static-test", sd)
	_, err := infosync.GlobalInfoSyncerInit(context.Background(), dom.DDL().GetID(), dom.ServerID, nil, nil, nil, client, keyspace.CodecV1, true, dom.InfoCache())
	require.NoError(t, err)
	restoreMockPD := func() {
		_, err := infosync.GlobalInfoSyncerInit(context.Background(), dom.DDL().GetID(), dom.ServerID, nil, nil, nil, nil, keyspace.CodecV1, true, dom.InfoCache())
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		restoreMockPD()
		client.Close()
		sd.Close()
		server.Close()
	})

	// 1. ALTER TABLEGROUP DROP TABLES must fail closed and leave metadata intact.
	prevHits := affinityPatchHits.Load()
	err = tk.ExecToErr("alter tablegroup tg_static drop tables tg_static_db.t1")
	require.Error(t, err)
	require.Contains(t, err.Error(), "static RaftGroup key ranges are immutable")
	require.Greater(t, affinityPatchHits.Load(), prevHits)
	persisted, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetTableGroup(tgStatic.ID)
	require.NoError(t, err)
	require.Len(t, persisted.Tables, 2)
	require.Len(t, persisted.AffinityGroups[0].Tables, 2)

	// 2. DROP TABLE must fail closed without dropping the table or corrupting TableGroupInfo.
	prevHits = affinityPatchHits.Load()
	err = tk.ExecToErr("drop table tg_static_db.t1")
	require.Error(t, err)
	require.Contains(t, err.Error(), "static RaftGroup key ranges are immutable")
	require.Greater(t, affinityPatchHits.Load(), prevHits)
	tk.MustQuery("select id from tg_static_db.t1").Check(testkit.Rows("1"))
	persisted, err = meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetTableGroup(tgStatic.ID)
	require.NoError(t, err)
	require.Len(t, persisted.Tables, 2)
	require.Len(t, persisted.AffinityGroups[0].Tables, 2)

	// 3. DROP DATABASE must fail closed without dropping the database or corrupting TableGroupInfo.
	prevHits = affinityPatchHits.Load()
	err = tk.ExecToErr("drop database tg_static_db")
	require.Error(t, err)
	require.Contains(t, err.Error(), "static RaftGroup key ranges are immutable")
	require.Greater(t, affinityPatchHits.Load(), prevHits)
	tk.MustQuery("select id from tg_static_db.t1").Check(testkit.Rows("1"))
	persisted, err = meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetTableGroup(tgStatic.ID)
	require.NoError(t, err)
	require.Len(t, persisted.Tables, 2)

	// 4. TRUNCATE TABLE must fail closed without losing data or changing PhysicalTableID.
	prevHits = affinityPatchHits.Load()
	err = tk.ExecToErr("truncate table tg_static_db.t1")
	require.Error(t, err)
	require.Contains(t, err.Error(), "static RaftGroup key ranges are immutable")
	require.Greater(t, affinityPatchHits.Load(), prevHits)
	tk.MustQuery("select id from tg_static_db.t1").Check(testkit.Rows("1"))
	persisted, err = meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetTableGroup(tgStatic.ID)
	require.NoError(t, err)
	require.Equal(t, origT1ID, persisted.AffinityGroups[0].Tables[0].PhysicalTableID)

	// 5. TRUNCATE PARTITION must fail closed, roll back cleanly, and preserve partition ID and data.
	prevHits = affinityPatchHits.Load()
	err = tk.ExecToErr("alter table tg_static_db.pt1 truncate partition p0")
	require.Error(t, err)
	require.Contains(t, err.Error(), "static RaftGroup key ranges are immutable")
	require.Greater(t, affinityPatchHits.Load(), prevHits)
	tk.MustQuery("select id from tg_static_db.pt1 order by id").Check(testkit.Rows("1", "11"))
	persistedP, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetTableGroup(tgStaticP.ID)
	require.NoError(t, err)
	require.Equal(t, origP0ID, persistedP.AffinityGroups[0].Tables[0].PhysicalTableID)
	pt1Info, err := dom.InfoSchema().TableInfoByName(pmodel.NewCIStr("tg_static_db"), pmodel.NewCIStr("pt1"))
	require.NoError(t, err)
	require.Equal(t, model.ActionNone, pt1Info.Partition.DDLAction)
	require.Equal(t, origP0ID, pt1Info.Partition.Definitions[0].ID)

	// 6. When PD allows range mutation (non-static / pending), DROP TABLE + RECOVER TABLE succeeds cleanly.
	restoreMockPD()
	ddlutil.EmulatorGCDisable()
	t.Cleanup(ddlutil.EmulatorGCEnable)
	safePoint := time.Now().Add(-time.Hour).Format(tikvutil.GCTimeFormat)
	tk.MustExec(fmt.Sprintf("insert high_priority into mysql.tidb values ('tikv_gc_safe_point', '%s', '') on duplicate key update variable_value = '%s'", safePoint, safePoint))
	tk.MustExec("drop table tg_static_db.t1")
	tk.MustQuery("select table_name from information_schema.tablegroups where tablegroup='tg_static'").Check(testkit.Rows("t2"))
	tk.MustExec("recover table tg_static_db.t1")
	tk.MustQuery("select id from tg_static_db.t1").Check(testkit.Rows("1"))
	tk.MustQuery("select table_name from information_schema.tablegroups where tablegroup='tg_static'").Check(testkit.Rows("t2"))

	// 7. RECOVER TABLE must fail if an active TableGroup still references the recovered
	// table's physical table ID or table name (preventing split-brain recovery).
	tk.MustExec("drop table tg_static_db.t1")
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	staleTG, err := m.GetTableGroup(tgStatic.ID)
	require.NoError(t, err)
	staleTG.AffinityGroups[0].Tables = append(staleTG.AffinityGroups[0].Tables, model.PhysicalTableInfo{
		TableName:       model.TableName{DB: "tg_static_db", Table: "ghost_alias"},
		PhysicalTableID: origT1ID,
	})
	require.NoError(t, m.UpdateTableGroup(staleTG))
	require.NoError(t, txn.Commit(context.Background()))
	require.NoError(t, dom.Reload())
	tk.MustGetErrCode("recover table tg_static_db.t1", errno.ErrTableGroupNotSupported)
	tk.MustGetErrCode("flashback table tg_static_db.t1 to t1_fb", errno.ErrTableGroupNotSupported)
}
