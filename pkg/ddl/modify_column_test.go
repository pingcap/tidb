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

package ddl_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/serverstate"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func batchInsert(tk *testkit.TestKit, tbl string, start, end int) {
	dml := fmt.Sprintf("insert into %s values", tbl)
	for i := start; i < end; i++ {
		dml += fmt.Sprintf("(%d, %d, %d)", i, i, i)
		if i != end-1 {
			dml += ","
		}
	}
	tk.MustExec(dml)
}

func TestModifyColumnReorgInfo(t *testing.T) {
	store := testkit.CreateMockStore(t)

	limit := vardef.GetDDLErrorCountLimit()
	vardef.SetDDLErrorCountLimit(5)
	defer func() {
		vardef.SetDDLErrorCountLimit(limit)
	}()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 (c1 int, c2 int, c3 int, index idx(c2), index idx1(c1, c2));")

	sql := "alter table t1 change c2 c2 varchar(16);"
	// defaultBatchSize is equal to ddl.defaultBatchSize
	base := defaultBatchSize * 8
	// add some rows
	batchInsert(tk, "t1", 0, base)
	// Make sure the count of regions more than backfill workers.
	tk.MustQuery("split table t1 between (0) and (8192) regions 8;").Check(testkit.Rows("8 1"))

	tbl := external.GetTableByName(t, tk, "test", "t1")

	// Check insert null before job first update.
	var checkErr error
	var currJob *model.Job
	var elements []*meta.Element
	ctx := mock.NewContext()
	ctx.Store = store
	times := 0
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if tbl.Meta().ID != job.TableID || checkErr != nil || job.SchemaState != model.StateWriteReorganization {
			return
		}
		if job.Type == model.ActionModifyColumn {
			if times == 0 {
				times++
			}
		}
		if job.Type == model.ActionAddIndex {
			if times == 1 {
				times++
				return
			}
			tbl := external.GetTableByName(t, tk, "test", "t1")
			indexInfo := tbl.Meta().FindIndexByName("idx2")
			elements = []*meta.Element{{ID: indexInfo.ID, TypeKey: meta.IndexElementKey}}
		}
	})

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/modifyColumnTypeWithData", func(job *model.Job, args model.JobArgs) {
		if tbl.Meta().ID == job.TableID &&
			checkErr == nil &&
			job.SchemaState == model.StateDeleteOnly &&
			job.Type == model.ActionModifyColumn {
			currJob = job
			a := args.(*model.ModifyColumnArgs)
			elements = ddl.BuildElements(a.ChangingColumn, a.ChangingIdxs)
		}
	})

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockGetIndexRecordErr", `return("cantDecodeRecordErr")`))
	err := tk.ExecToErr(sql)
	require.EqualError(t, err, "[ddl:8202]Cannot decode index value, because mock can't decode record error")
	require.NoError(t, checkErr)
	// Check whether the reorg information is cleaned up when executing "modify column" failed.
	checkReorgHandle := func(gotElements, expectedElements []*meta.Element) {
		require.Equal(t, len(expectedElements), len(gotElements))
		for i, e := range gotElements {
			require.Equal(t, expectedElements[i], e)
		}
		// check the consistency of the tables.
		currJobID := strconv.FormatInt(currJob.ID, 10)
		tk.MustQuery("select job_id, reorg, schema_ids, table_ids, type, processing from mysql.tidb_ddl_job where job_id = " + currJobID).Check(testkit.Rows())
		tk.MustQuery("select job_id from mysql.tidb_ddl_history where job_id = " + currJobID).Check(testkit.Rows(currJobID))
		tk.MustQuery("select job_id, ele_id, ele_type, physical_id from mysql.tidb_ddl_reorg where job_id = " + currJobID).Check(testkit.Rows())
		require.NoError(t, sessiontxn.NewTxn(context.Background(), ctx))
		e, start, end, physicalID, err := ddl.NewReorgHandlerForTest(testkit.NewTestKit(t, store).Session()).GetDDLReorgHandle(currJob)
		require.Error(t, err, "Error not ErrDDLReorgElementNotExists, found orphan row in tidb_ddl_reorg for job.ID %d: e: '%s', physicalID: %d, start: 0x%x end: 0x%x", currJob.ID, e, physicalID, start, end)
		require.True(t, meta.ErrDDLReorgElementNotExist.Equal(err))
		require.Nil(t, e)
		require.Nil(t, start)
		require.Nil(t, end)
		require.Zero(t, physicalID)
	}
	expectedElements := []*meta.Element{
		{ID: 4, TypeKey: meta.ColumnElementKey},
		{ID: 3, TypeKey: meta.IndexElementKey},
		{ID: 4, TypeKey: meta.IndexElementKey}}
	checkReorgHandle(elements, expectedElements)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockGetIndexRecordErr"))
	tk.MustExec("admin check table t1")

	// Check whether the reorg information is cleaned up when executing "modify column" successfully.
	// Test encountering a "notOwnerErr" error which caused the processing backfill job to exit halfway.
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockGetIndexRecordErr", `return("modifyColumnNotOwnerErr")`))
	tk.MustExec(sql)
	expectedElements = []*meta.Element{
		{ID: 5, TypeKey: meta.ColumnElementKey},
		{ID: 5, TypeKey: meta.IndexElementKey},
		{ID: 6, TypeKey: meta.IndexElementKey}}
	checkReorgHandle(elements, expectedElements)
	tk.MustExec("admin check table t1")
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockGetIndexRecordErr"))

	// Test encountering a "notOwnerErr" error which caused the processing backfill job to exit halfway.
	// During the period, the old TiDB version(do not exist the element information) is upgraded to the new TiDB version.
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockGetIndexRecordErr", `return("addIdxNotOwnerErr")`))
	tk.MustExec("alter table t1 add index idx2(c1)")
	expectedElements = []*meta.Element{
		{ID: 7, TypeKey: meta.IndexElementKey}}
	checkReorgHandle(elements, expectedElements)
	tk.MustExec("admin check table t1")
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockGetIndexRecordErr"))
}

func TestModifyColumnNullToNotNullWithChangingVal2(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// insert null value before modifying column
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeDoModifyColumnSkipReorgCheck", func() {
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("insert into test.tt values (NULL, NULL)")
	})

	tk.MustExec("drop table if exists tt;")
	tk.MustExec(`create table tt (a bigint, b int);`)
	tk.MustExec("insert into tt values (1,1),(2,2),(3,3);")
	err := tk.ExecToErr("alter table tt modify a int not null;")
	require.EqualError(t, err, "[ddl:1138]Invalid use of NULL value")
	tk.MustExec("drop table tt")
}

func TestModifyColumnNullToNotNull(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, 600*time.Millisecond)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)

	tk1.MustExec("use test")
	tk2.MustExec("use test")

	tk1.MustExec("create table t1 (c1 int, c2 int)")

	tbl := external.GetTableByName(t, tk1, "test", "t1")

	// Check insert null before job first update.
	tk1.MustExec("delete from t1")
	once := sync.Once{}
	var checkErr error
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if tbl.Meta().ID != job.TableID {
			return
		}
		once.Do(func() {
			checkErr = tk2.ExecToErr("insert into t1 values ()")
		})
	})
	err := tk1.ExecToErr("alter table t1 change c2 c2 int not null")
	require.NoError(t, checkErr)
	require.EqualError(t, err, "[ddl:1138]Invalid use of NULL value")
	tk1.MustQuery("select * from t1").Check(testkit.Rows("<nil> <nil>"))

	// Check insert error when column has PreventNullInsertFlag.
	tk1.MustExec("delete from t1")
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if tbl.Meta().ID != job.TableID {
			return
		}

		if job.State != model.JobStateRunning {
			return
		}
		// now c2 has PreventNullInsertFlag, an error is expected.
		checkErr = tk2.ExecToErr("insert into t1 values ()")
	})
	tk1.MustExec("alter table t1 change c2 c2 int not null")
	require.EqualError(t, checkErr, "[table:1048]Column 'c2' cannot be null")

	c2 := external.GetModifyColumn(t, tk1, "test", "t1", "c2", false)
	require.True(t, mysql.HasNotNullFlag(c2.GetFlag()))
	require.False(t, mysql.HasPreventNullInsertFlag(c2.GetFlag()))
	err = tk1.ExecToErr("insert into t1 values ();")
	require.EqualError(t, err, "[table:1364]Field 'c2' doesn't have a default value")
}

func TestModifyColumnNullToNotNullWithChangingVal(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, 600*time.Millisecond)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)

	tk1.MustExec("use test")
	tk2.MustExec("use test")

	tk1.MustExec("create table t1 (c1 int, c2 int)")

	tbl := external.GetTableByName(t, tk1, "test", "t1")

	// Check insert null before job first update.
	tk1.MustExec("delete from t1")
	once := sync.Once{}
	var checkErr error
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if tbl.Meta().ID != job.TableID {
			return
		}
		once.Do(func() {
			// Insert null value to make modify column fail.
			require.NoError(t, tk2.ExecToErr("insert into t1 values ()"))
		})
	})
	err := tk1.ExecToErr("alter table t1 change c2 c2 tinyint not null")
	require.NoError(t, checkErr)
	require.EqualError(t, err, "[ddl:1138]Invalid use of NULL value")
	tk1.MustQuery("select * from t1").Check(testkit.Rows("<nil> <nil>"))

	// Check insert error when column has PreventNullInsertFlag.
	tk1.MustExec("delete from t1")
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterModifyColumnStateDeleteOnly", func(_ int64) {
		err = tk2.ExecToErr("insert into t1 values ()")
		require.EqualError(t, checkErr, "[table:1048]Column 'c2' cannot be null")
	})
	tk1.MustExec("alter table t1 change c2 c2 tinyint not null")

	c2 := external.GetModifyColumn(t, tk1, "test", "t1", "c2", false)
	require.True(t, mysql.HasNotNullFlag(c2.GetFlag()))
	require.False(t, mysql.HasPreventNullInsertFlag(c2.GetFlag()))
	require.EqualError(t, tk1.ExecToErr("insert into t1 values ()"), "[table:1364]Field 'c2' doesn't have a default value")

	c2 = external.GetModifyColumn(t, tk1, "test", "t1", "c2", false)
	require.Equal(t, mysql.TypeTiny, c2.FieldType.GetType())
}

func TestModifyColumnBetweenStringTypes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// varchar to varchar
	tk.MustExec("create table tt (a varchar(10));")
	tk.MustExec("insert into tt values ('111'),('10000');")
	tk.MustExec("alter table tt change a a varchar(5);")
	mvc := external.GetModifyColumn(t, tk, "test", "tt", "a", false)
	require.Equal(t, 5, mvc.FieldType.GetFlen())
	tk.MustQuery("select * from tt").Check(testkit.Rows("111", "10000"))
	tk.MustGetErrMsg("alter table tt change a a varchar(4);", "[types:1265]Data truncated for column 'a', value is '10000'")
	tk.MustExec("alter table tt change a a varchar(100);")
	tk.MustQuery("select length(a) from tt").Check(testkit.Rows("3", "5"))

	// char to char
	tk.MustExec("drop table if exists tt;")
	tk.MustExec("create table tt (a char(10));")
	tk.MustExec("insert into tt values ('111'),('10000');")
	tk.MustExec("alter table tt change a a char(5);")
	mc := external.GetModifyColumn(t, tk, "test", "tt", "a", false)
	require.Equal(t, 5, mc.FieldType.GetFlen())
	tk.MustQuery("select * from tt").Check(testkit.Rows("111", "10000"))
	tk.MustGetErrMsg("alter table tt change a a char(4);", "[types:1265]Data truncated for column 'a', value is '10000'")
	tk.MustExec("alter table tt change a a char(100);")
	tk.MustQuery("select length(a) from tt").Check(testkit.Rows("3", "5"))

	// binary to binary
	tk.MustExec("drop table if exists tt;")
	tk.MustExec("create table tt (a binary(10));")
	tk.MustExec("insert into tt values ('111'),('10000');")
	tk.MustGetErrMsg("alter table tt change a a binary(5);", "[types:1265]Data truncated for column 'a', value is '111\x00\x00\x00\x00\x00\x00\x00'")
	mb := external.GetModifyColumn(t, tk, "test", "tt", "a", false)
	require.Equal(t, 10, mb.FieldType.GetFlen())
	tk.MustQuery("select * from tt").Check(testkit.Rows("111\x00\x00\x00\x00\x00\x00\x00", "10000\x00\x00\x00\x00\x00"))
	tk.MustGetErrMsg("alter table tt change a a binary(4);", "[types:1265]Data truncated for column 'a', value is '111\x00\x00\x00\x00\x00\x00\x00'")
	tk.MustExec("alter table tt change a a binary(12);")
	tk.MustQuery("select * from tt").Check(testkit.Rows("111\x00\x00\x00\x00\x00\x00\x00\x00\x00", "10000\x00\x00\x00\x00\x00\x00\x00"))
	tk.MustQuery("select length(a) from tt").Check(testkit.Rows("12", "12"))

	// varbinary to varbinary
	tk.MustExec("drop table if exists tt;")
	tk.MustExec("create table tt (a varbinary(10));")
	tk.MustExec("insert into tt values ('111'),('10000');")
	tk.MustExec("alter table tt change a a varbinary(5);")
	mvb := external.GetModifyColumn(t, tk, "test", "tt", "a", false)
	require.Equal(t, 5, mvb.FieldType.GetFlen())
	tk.MustQuery("select * from tt").Check(testkit.Rows("111", "10000"))
	tk.MustGetErrMsg("alter table tt change a a varbinary(4);", "[types:1265]Data truncated for column 'a', value is '10000'")
	tk.MustExec("alter table tt change a a varbinary(12);")
	tk.MustQuery("select * from tt").Check(testkit.Rows("111", "10000"))
	tk.MustQuery("select length(a) from tt").Check(testkit.Rows("3", "5"))

	// varchar to char
	tk.MustExec("drop table if exists tt;")
	tk.MustExec("create table tt (a varchar(10));")
	tk.MustExec("insert into tt values ('111'),('10000');")

	tk.MustExec("alter table tt change a a char(10);")
	c2 := external.GetModifyColumn(t, tk, "test", "tt", "a", false)
	require.Equal(t, mysql.TypeString, c2.FieldType.GetType())
	require.Equal(t, 10, c2.FieldType.GetFlen())
	tk.MustQuery("select * from tt").Check(testkit.Rows("111", "10000"))
	tk.MustGetErrMsg("alter table tt change a a char(4);", "[types:1265]Data truncated for column 'a', value is '10000'")

	// char to text
	tk.MustExec("alter table tt change a a text;")
	c2 = external.GetModifyColumn(t, tk, "test", "tt", "a", false)
	require.Equal(t, mysql.TypeBlob, c2.FieldType.GetType())

	// text to set
	tk.MustGetErrMsg("alter table tt change a a set('111', '2222');", "[types:1265]Data truncated for column 'a', value is '10000'")
	tk.MustExec("alter table tt change a a set('111', '10000');")
	c2 = external.GetModifyColumn(t, tk, "test", "tt", "a", false)
	require.Equal(t, mysql.TypeSet, c2.FieldType.GetType())
	tk.MustQuery("select * from tt").Check(testkit.Rows("111", "10000"))

	// set to set
	tk.MustExec("alter table tt change a a set('10000', '111');")
	c2 = external.GetModifyColumn(t, tk, "test", "tt", "a", false)
	require.Equal(t, mysql.TypeSet, c2.FieldType.GetType())
	tk.MustQuery("select * from tt").Check(testkit.Rows("111", "10000"))

	// set to enum
	tk.MustGetErrMsg("alter table tt change a a enum('111', '2222');", "[types:1265]Data truncated for column 'a', value is '10000'")
	tk.MustExec("alter table tt change a a enum('111', '10000');")
	c2 = external.GetModifyColumn(t, tk, "test", "tt", "a", false)
	require.Equal(t, mysql.TypeEnum, c2.FieldType.GetType())
	tk.MustQuery("select * from tt").Check(testkit.Rows("111", "10000"))
	tk.MustExec("alter table tt change a a enum('10000', '111');")
	tk.MustQuery("select * from tt where a = 1").Check(testkit.Rows("10000"))
	tk.MustQuery("select * from tt where a = 2").Check(testkit.Rows("111"))

	// no-strict mode
	tk.MustExec(`set @@sql_mode="";`)
	tk.MustExec("alter table tt change a a enum('111', '2222');")
	tk.MustQuery("show warnings").Check(testkit.RowsWithSep("|", "Warning|1265|Data truncated for column 'a', value is '10000'"))

	tk.MustExec("drop table tt;")
}

func TestModifyColumnCharset(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_mcc(a varchar(8) charset utf8, b varchar(8) charset utf8)")

	result := tk.MustQuery(`show create table t_mcc`)
	result.Check(testkit.Rows(
		"t_mcc CREATE TABLE `t_mcc` (\n" +
			"  `a` varchar(8) CHARACTER SET utf8 COLLATE utf8_bin DEFAULT NULL,\n" +
			"  `b` varchar(8) CHARACTER SET utf8 COLLATE utf8_bin DEFAULT NULL\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	tk.MustExec("alter table t_mcc modify column a varchar(8);")
	tbl := external.GetTableByName(t, tk, "test", "t_mcc")
	tbl.Meta().Version = model.TableInfoVersion0
	// When the table version is TableInfoVersion0, the following statement don't change "b" charset.
	// So the behavior is not compatible with MySQL.
	tk.MustExec("alter table t_mcc modify column b varchar(8);")
	result = tk.MustQuery(`show create table t_mcc`)
	result.Check(testkit.Rows(
		"t_mcc CREATE TABLE `t_mcc` (\n" +
			"  `a` varchar(8) DEFAULT NULL,\n" +
			"  `b` varchar(8) CHARACTER SET utf8 COLLATE utf8_bin DEFAULT NULL\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
}

func TestModifyColumnTime(t *testing.T) {
	now := time.Now().UTC()
	now = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	timeToDate1 := now.Format("2006-01-02")
	timeToDate2 := now.AddDate(0, 0, 30).Format("2006-01-02")
	timeToDatetime1 := now.Add(20 * time.Hour).Add(12 * time.Second).Format("2006-01-02 15:04:05")
	timeToDatetime2 := now.Add(20 * time.Hour).Format("2006-01-02 15:04:05")
	timeToDatetime3 := now.Add(12 * time.Second).Format("2006-01-02 15:04:05")
	timeToDatetime4 := now.AddDate(0, 0, 30).Add(20 * time.Hour).Add(12 * time.Second).Format("2006-01-02 15:04:05")
	timeToDatetime5 := now.AddDate(0, 0, 30).Add(20 * time.Hour).Format("2006-01-02 15:04:05")
	timeToTimestamp1 := now.Add(20 * time.Hour).Add(12 * time.Second).Format("2006-01-02 15:04:05")
	timeToTimestamp2 := now.Add(20 * time.Hour).Format("2006-01-02 15:04:05")
	timeToTimestamp3 := now.Add(12 * time.Second).Format("2006-01-02 15:04:05")
	timeToTimestamp4 := now.AddDate(0, 0, 30).Add(20 * time.Hour).Add(12 * time.Second).Format("2006-01-02 15:04:05")
	timeToTimestamp5 := now.AddDate(0, 0, 30).Add(20 * time.Hour).Format("2006-01-02 15:04:05")

	tests := []testModifyColumnTimeCase{
		// time to date
		{"time", `"30 20:00:12"`, "date", timeToDate2, 0},
		{"time", `"30 20:00"`, "date", timeToDate2, 0},
		{"time", `"30 20"`, "date", timeToDate2, 0},
		{"time", `"20:00:12"`, "date", timeToDate1, 0},
		{"time", `"20:00"`, "date", timeToDate1, 0},
		{"time", `"12"`, "date", timeToDate1, 0},
		{"time", `"200012"`, "date", timeToDate1, 0},
		{"time", `200012`, "date", timeToDate1, 0},
		{"time", `0012`, "date", timeToDate1, 0},
		{"time", `12`, "date", timeToDate1, 0},
		{"time", `"30 20:00:12.498"`, "date", timeToDate2, 0},
		{"time", `"20:00:12.498"`, "date", timeToDate1, 0},
		{"time", `"200012.498"`, "date", timeToDate1, 0},
		{"time", `200012.498`, "date", timeToDate1, 0},
		// time to datetime
		{"time", `"30 20:00:12"`, "datetime", timeToDatetime4, 0},
		{"time", `"30 20:00"`, "datetime", timeToDatetime5, 0},
		{"time", `"30 20"`, "datetime", timeToDatetime5, 0},
		{"time", `"20:00:12"`, "datetime", timeToDatetime1, 0},
		{"time", `"20:00"`, "datetime", timeToDatetime2, 0},
		{"time", `"12"`, "datetime", timeToDatetime3, 0},
		{"time", `"200012"`, "datetime", timeToDatetime1, 0},
		{"time", `200012`, "datetime", timeToDatetime1, 0},
		{"time", `0012`, "datetime", timeToDatetime3, 0},
		{"time", `12`, "datetime", timeToDatetime3, 0},
		{"time", `"30 20:00:12.498"`, "datetime", timeToDatetime4, 0},
		{"time", `"20:00:12.498"`, "datetime", timeToDatetime1, 0},
		{"time", `"200012.498"`, "datetime", timeToDatetime1, 0},
		{"time", `200012.498`, "datetime", timeToDatetime1, 0},
		// time to timestamp
		{"time", `"30 20:00:12"`, "timestamp", timeToTimestamp4, 0},
		{"time", `"30 20:00"`, "timestamp", timeToTimestamp5, 0},
		{"time", `"30 20"`, "timestamp", timeToTimestamp5, 0},
		{"time", `"20:00:12"`, "timestamp", timeToTimestamp1, 0},
		{"time", `"20:00"`, "timestamp", timeToTimestamp2, 0},
		{"time", `"12"`, "timestamp", timeToTimestamp3, 0},
		{"time", `"200012"`, "timestamp", timeToTimestamp1, 0},
		{"time", `200012`, "timestamp", timeToTimestamp1, 0},
		{"time", `0012`, "timestamp", timeToTimestamp3, 0},
		{"time", `12`, "timestamp", timeToTimestamp3, 0},
		{"time", `"30 20:00:12.498"`, "timestamp", timeToTimestamp4, 0},
		{"time", `"20:00:12.498"`, "timestamp", timeToTimestamp1, 0},
		{"time", `"200012.498"`, "timestamp", timeToTimestamp1, 0},
		{"time", `200012.498`, "timestamp", timeToTimestamp1, 0},
	}
	testModifyColumnTime(t, tests)
}

type testModifyColumnTimeCase struct {
	from   string
	value  string
	to     string
	expect string
	err    uint16
}

func testModifyColumnTime(t *testing.T, tests []testModifyColumnTimeCase) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@global.tidb_ddl_error_count_limit = 3")
	tk.MustExec("set @@time_zone=UTC")

	defer func() {
		tk.MustExec("set @@global.tidb_ddl_error_count_limit = default")
		tk.MustExec("set @@time_zone=default")
	}()

	for _, test := range tests {
		comment := fmt.Sprintf("%+v", test)
		tk.MustExec("drop table if exists t_mc")
		tk.MustExec(fmt.Sprintf("create table t_mc(a %s)", test.from))
		tk.MustExec(fmt.Sprintf(`insert into t_mc (a) values (%s)`, test.value))
		_, err := tk.Exec(fmt.Sprintf(`alter table t_mc modify a %s`, test.to))
		if test.err != 0 {
			require.Error(t, err, comment)
			require.Regexp(t, fmt.Sprintf(".*[ddl:%d].*", test.err), err.Error(), comment)
			continue
		}
		require.NoError(t, err, comment)
		tk.MustQuery("select a from t_mc").Check(testkit.Rows(test.expect))
	}
}

// TestModifyColumnTypeWhenInterception is to test modifying column type with warnings intercepted by
// reorg timeout, not owner error and so on.
func TestModifyColumnTypeWhenInterception(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Test normal warnings.
	tk.MustExec("create table t(a int primary key, b decimal(4,2))")

	count := defaultBatchSize * 4
	// Add some rows.
	dml := "insert into t values"
	for i := 1; i <= count; i++ {
		dml += fmt.Sprintf("(%d, %f)", i, 11.22)
		if i != count {
			dml += ","
		}
	}
	tk.MustExec(dml)
	// Make the regions scale like: [1, 1024), [1024, 2048), [2048, 3072), [3072, 4096]
	tk.MustQuery("split table t between(0) and (4096) regions 4")

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/MockReorgTimeoutInOneRegion", `return(true)`)
	tk.MustExec("alter table t modify column b decimal(3,1)")
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1292 4096 warnings with this error code, first warning: Truncated incorrect DECIMAL value: '11.22'"))
}

func TestModifyColumnWithIndexesWriteConflict(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/disableLossyDDLOptimization", "return(true)")

	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@global.tidb_general_log=1;")
	tk.MustExec(`
		CREATE TABLE t (
			id int NOT NULL AUTO_INCREMENT,
			val0 varchar(16) NOT NULL,
			val1 int NOT NULL,
			padding varchar(256) NOT NULL DEFAULT '',
			PRIMARY KEY (id)
		);
	`)
	tk.MustExec("CREATE INDEX val0_idx ON t (val0)")
	tk.MustExec("insert into t (val0, val1, padding) values ('1', 1, 'a'), ('2', 2, 'b'), ('3', 3, 'c')")

	conflictOnce := sync.Once{}
	conflictCh := make(chan struct{})
	tk1 := testkit.NewTestKit(t, store)
	failpoint.EnableCall("github.com/pingcap/tidb/pkg/table/tables/duringTableCommonRemoveRecord", func(tblInfo *model.TableInfo) {
		if tblInfo.Name.L == "t" {
			conflictOnce.Do(func() {
				tk1.MustExec("use test")
				// inject a write conflict for the delete DML.
				tk1.MustExec("update t set val0 = '100' where id = 1;")
				close(conflictCh)
			})
		}
	})
	deleteOnce := sync.Once{}
	insertOnce := sync.Once{}
	tk2 := testkit.NewTestKit(t, store)
	tk3 := testkit.NewTestKit(t, store)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterReorgWorkForModifyColumn", func() {
		deleteOnce.Do(func() {
			go func() {
				tk2.MustExec("use test")
				tk2.MustExec("delete from t where id = 1;")
			}()
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/infoschema/issyncer/afterLoadSchemaDiffs", func(int64) {
				insertOnce.Do(func() {
					tk3.MustExec("use test")
					tk3.MustExec("insert into t (val0, val1, padding) values ('4', 4, 'd');")
				})
			})
			<-conflictCh
		})
	})
	tk.MustExec("alter table t modify column val0 varchar(8) not null;")
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t order by id;").Check(testkit.Rows(
		"2 2 2 b",
		"3 3 3 c",
		"4 4 4 d"))
}

func TestMultiSchemaModifyColumnWithSkipReorg(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a varchar(16), b bigint, c bigint, index i1(a), index i2(b), index i3(c), index i4(a, b))")
	tk.MustExec("insert into t values ('a  ', 1, 1), ('b  ', 2, 2), ('c ', 3, 3)")
	oldMeta := external.GetTableByName(t, tk, "test", "t").Meta()

	tk.MustExec("alter table t modify column a char(8) after b, modify column b int after a")
	tk.MustExec("admin check table t")
	newMeta := external.GetTableByName(t, tk, "test", "t").Meta()

	// the offset and ID of b should be unchanged
	require.Equal(t, oldMeta.Columns[1].ID, newMeta.Columns[1].ID)
}

func TestModifyColumnWithSkipReorg(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// INT -> MEDIUMINT
	tk.MustExec("create table t(a int, b int, index i1(a), index i2(b), index i3(a, b))")
	tk.MustExec("insert into t values (1, 1), (2, 2), (3, 3)")
	oldMeta := external.GetTableByName(t, tk, "test", "t").Meta()

	// insert should fail by new column type check
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterDoModifyColumnSkipReorgCheck", func() {
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExecToErr("insert into test.t values (2147483648, 2147483648)")
	})
	tk.MustExec("alter table t modify column b mediumint not null")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterDoModifyColumnSkipReorgCheck")
	newMeta := external.GetTableByName(t, tk, "test", "t").Meta()

	// ID should be the same.
	require.Equal(t, oldMeta.Columns[1].ID, newMeta.Columns[1].ID)
	require.Nil(t, newMeta.Columns[1].ChangingFieldType)
	tk.MustExec("admin check table t")

	tk.MustExec("create table t_varchar (c varchar(4))")
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterDoModifyColumnSkipReorgCheck", func() {
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("insert into test.t_varchar values ('')")
		if err := tk2.ExecToErr("insert into test.t_varchar values (' ')"); err == nil {
			t.Error("expected VARCHAR(0) to reject a space after the length check")
		}
	})
	tk.MustExec("alter table t_varchar modify c varchar(0)")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterDoModifyColumnSkipReorgCheck")
	tk.MustQuery("select length(c) from t_varchar").Check(testkit.Rows("0"))

	// insert should succeed before adding flag, and this will make modify column fail.
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeDoModifyColumnSkipReorgCheck", func() {
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("insert into test.t values (512, 512)")
	})
	tk.MustExecToErr("alter table t modify column b tinyint not null")

	// VARCHAR -> CHAR
	var gotTp model.ModifyColumnType
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
		gotTp = tp
	})

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a varchar(10))")
	tk.MustExec("insert into t values ('a '), ('b ')")
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/modifyColumnTypeWithData", func(*model.Job, model.JobArgs) {
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		tk2.MustExec("insert into t values ('a ')")
	})
	tk.MustExec("alter table t modify column a char(5)")
	tk.MustExec("admin check table t")
	require.Equal(t, model.ModifyTypeReorg, gotTp)

	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a varchar(10))")
	tk.MustExec("insert into t values ('a'), ('b')")
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterDoModifyColumnSkipReorgCheck", func() {
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		tk2.MustExecToErr("insert into t values ('a ')")
	})
	tk.MustExec("alter table t modify column a char(5)")
	tk.MustExec("admin check table t")
	require.Equal(t, model.ModifyTypeNoReorgWithCheck, gotTp)
}

func testRenameWithPrimaryKeyRollback(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	observer := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_enable_clustered_index = off")
	tk.MustExec("create table t(a int, b int)")
	tk.MustExec("insert into t values (1, 2)")

	var observed atomic.Bool
	const fp = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep"
	testfailpoint.EnableCall(t, fp, func(job *model.Job) {
		if job.Type != model.ActionMultiSchemaChange {
			return
		}
		subs := job.MultiSchemaInfo.SubJobs
		pk, rename := subs[0], subs[1]
		// Cancel after both sub-jobs have staged, just before the atomic commit.
		if job.IsRunning() && !pk.Revertible && !rename.Revertible {
			job.State = model.JobStateCancelling
			return
		}
		if !job.IsRollingback() || pk.SchemaState != model.StateWriteReorganization || !rename.IsFinished() {
			return
		}
		observed.Store(true)
		if rename.State != model.JobStateCancelled {
			t.Errorf("expected rename to be cancelled directly, got %v", rename.State)
		}
		col := external.GetModifyColumn(t, observer, "test", "t", "b", false)
		if col == nil || !mysql.HasPreventNullInsertFlag(col.GetFlag()) {
			t.Error("rename cleared the primary key's PreventNullInsertFlag")
		}
	})
	tk.MustGetErrCode("alter table t rename column b to x, add primary key(x)", int(dbterror.ErrCancelledDDLJob.Code()))
	testfailpoint.Disable(t, fp)
	require.True(t, observed.Load())
	tk.MustExec("insert into t(b) values (null)")
	tk.MustQuery("show index from t").Check(testkit.Rows())
	tk.MustExec("admin check table t")
}

// TestModifyColumnRollbackKeepsOriginalNotNull covers issue #70787:
// a failed MODIFY COLUMN must not drop an original NOT NULL constraint on rollback.
func TestModifyColumnRollbackKeepsOriginalNotNull(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set session sql_mode = 'STRICT_TRANS_TABLES'")

	assertNotNullPreserved := func(t *testing.T, colName string) {
		t.Helper()
		col := external.GetModifyColumn(t, tk, "test", "t", colName, false)
		require.True(t, mysql.HasNotNullFlag(col.GetFlag()))
		require.False(t, mysql.HasPreventNullInsertFlag(col.GetFlag()))
		require.Nil(t, col.ChangingFieldType)
		require.EqualError(t, tk.ExecToErr(fmt.Sprintf("insert into t (id, %s) values (100, null)", colName)),
			fmt.Sprintf("[table:1048]Column '%s' cannot be null", colName))
	}

	t.Run("NoReorgWithCheck", func(t *testing.T) {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, c int not null)")
		tk.MustExec("insert into t values (1, 1000), (2, 2000)")
		err := tk.ExecToErr("alter table t modify column c tinyint not null")
		require.ErrorContains(t, err, "Data truncated for column 'c'")
		col := external.GetModifyColumn(t, tk, "test", "t", "c", false)
		require.Equal(t, mysql.TypeLong, col.GetType())
		assertNotNullPreserved(t, "c")
	})

	t.Run("NullToNotNull", func(t *testing.T) {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, c int)")
		tk.MustExec("insert into t values (1, 1)")
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeDoModifyColumnSkipReorgCheck", func() {
			tk2 := testkit.NewTestKit(t, store)
			tk2.MustExec("insert into test.t values (2, null)")
		})
		err := tk.ExecToErr("alter table t modify column c tinyint not null")
		require.EqualError(t, err, "[ddl:1138]Invalid use of NULL value")
		col := external.GetModifyColumn(t, tk, "test", "t", "c", false)
		require.Equal(t, mysql.TypeLong, col.GetType())
		require.False(t, mysql.HasNotNullFlag(col.GetFlag()))
		require.False(t, mysql.HasPreventNullInsertFlag(col.GetFlag()))
		require.Nil(t, col.ChangingFieldType)
		tk.MustExec("insert into t values (3, null)")
	})

	t.Run("IndexReorg", func(t *testing.T) {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, c char(20) collate utf8mb4_bin not null, index idx(c))")
		tk.MustExec("insert into t values (1, 'abcdefghijklmnop')")
		err := tk.ExecToErr("alter table t modify column c varchar(10) collate utf8mb4_bin not null")
		require.ErrorContains(t, err, "Data truncated for column 'c'")
		col := external.GetModifyColumn(t, tk, "test", "t", "c", false)
		require.Equal(t, mysql.TypeString, col.GetType())
		assertNotNullPreserved(t, "c")
	})

	t.Run("TimestampBackfill", func(t *testing.T) {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (c datetime null, key kc (c))")
		// Commit a batch of NULLs before the out-of-range timestamp aborts the next batch.
		tk.MustExec("set tidb_ddl_reorg_batch_size = 32")
		tk.MustExec("insert into t values " + strings.Repeat("(null),", 32) + "('1960-01-01 00:00:00')")
		const alter = "alter table t modify column c timestamp not null"
		tk.MustGetErrCode(alter, mysql.ErrTruncatedWrongValue)
		tk.MustQuery("select count(*) from t ignore index (kc) where c is null").Check(testkit.Rows("32"))
		tk.MustQuery("select count(*) from t force index (kc) where c is null").Check(testkit.Rows("32"))
		tk.MustExec("admin check table t")

		tk.MustExec("delete from t where c is not null")
		tk.MustExec("set @start = current_timestamp")
		tk.MustExec(alter)
		tk.MustQuery("select count(*), count(distinct c) from t where c between @start and current_timestamp").Check(testkit.Rows("32 1"))
		tk.MustExec("admin check table t")
	})

	t.Run("RemovingTimestampUniqueAllowsNulls", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, c timestamp not null, unique key kc(c))")
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		tableID := external.GetTableByName(t, tk, "test", "t").Meta().ID
		var fired atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.TableID != tableID || job.Type != model.ActionModifyColumn || job.SchemaState != model.StatePublic {
				return
			}
			tbl, ok := dom.InfoSchema().TableByID(context.Background(), tableID)
			if !ok {
				t.Error("missing table after publication")
				return
			}
			for _, col := range tbl.Meta().Columns {
				if col.IsRemoving() && col.State == model.StateWriteOnly && !fired.Swap(true) {
					if _, err := tk2.Exec("insert into t values (1, null), (2, null)"); err != nil {
						t.Errorf("insert during cleanup failed: %v", err)
					}
				}
			}
		})
		tk.MustExec("alter table t modify column c datetime null")
		require.True(t, fired.Load())
		tk.MustQuery("select id, c from t order by id").Check(testkit.Rows("1 <nil>", "2 <nil>"))
		tk.MustExec("admin check table t")
	})

	updateBeforeBackfill := func(t *testing.T, tk *testkit.TestKit, alter string, statements ...string) {
		t.Helper()
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		tk2.MustExec("set timestamp = 1234567890")
		var jobID atomic.Int64
		var fired atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterModifyColumnStateDeleteOnly", func(id int64) {
			jobID.Store(id)
		})
		// Wait for the write-only schema to be committed and visible to DML.
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.ID != jobID.Load() || job.SchemaState != model.StateWriteOnly || fired.Swap(true) {
				return
			}
			for _, sql := range statements {
				if _, err := tk2.Exec(sql); err != nil {
					t.Errorf("%s failed: %v", sql, err)
				}
			}
		})
		tk.MustExec(alter)
		require.NotZero(t, jobID.Load())
		require.True(t, fired.Load())
	}

	t.Run("UpdateBeforeTimestampBackfill", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, c datetime null, n int, key kc(c))")
		tk.MustExec("insert into t values (1, '2020-01-01 00:00:00', 0), (2, null, 0)")
		tk.MustExec("set @start = current_timestamp")
		updateBeforeBackfill(t, tk, "alter table t modify column c timestamp not null", "update t set n = 1")
		tk.MustQuery("select n, c from t where id = 1").Check(testkit.Rows("1 2020-01-01 00:00:00"))
		tk.MustQuery("select n, c between @start and current_timestamp from t where id = 2").Check(testkit.Rows("1 1"))
		tk.MustExec("admin check table t")
	})

	t.Run("UpdateBeforeNullableBackfill", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, c int null, n int, key kc(c))")
		tk.MustExec("insert into t values (1, 42, 0)")
		updateBeforeBackfill(t, tk, "alter table t modify column c varchar(20) null",
			"begin", "update t set n = 1 where id = 1", "commit")
		tk.MustQuery("select n, c from t where id = 1").Check(testkit.Rows("1 42"))
		tk.MustExec("admin check table t")
	})

	t.Run("LegacyResumeTimestampBackfill", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, c datetime null, n int, key kc(c))")
		tk.MustExec("insert into t values (1, null, 0), (2, null, 0)")
		tk.MustExec("set time_zone = '+00:00'")
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		tk2.MustExec("set timestamp = 1234567890")

		tableID := external.GetTableByName(t, tk, "test", "t").Meta().ID
		nullTimestamp := func() string {
			tbl, ok := dom.InfoSchema().TableByID(context.Background(), tableID)
			if ok {
				for _, col := range tbl.Meta().Columns {
					if col.ChangeStateInfo != nil {
						return col.NullTimestamp
					}
				}
			}
			t.Error("missing changing column")
			return ""
		}
		var cleared, before, after atomic.Bool
		var persisted atomic.Value
		// Publish a legacy schema so concurrent DML also sees the missing timestamp.
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforePublishModifyColumnWriteReorg", func(col *model.ColumnInfo) {
			col.NullTimestamp = ""
			cleared.Store(true)
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", func(jobW *model.JobW) {
			job := jobW.Job
			if job.Type != model.ActionModifyColumn || job.SchemaState != model.StateWriteReorganization || before.Swap(true) {
				return
			}
			if nullTimestamp() != "" {
				t.Error("expected legacy schema without a timestamp")
			}
			if _, err := tk2.Exec("update t set n = 1"); err != nil {
				t.Errorf("update before backfill failed: %v", err)
			}
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterReorgWorkForModifyColumn", func() {
			if after.Swap(true) {
				return
			}
			persisted.Store(nullTimestamp())
			for _, sql := range []string{"update t set n = 2 where id = 1", "begin", "update t set n = 2 where id = 2", "commit"} {
				if _, err := tk2.Exec(sql); err != nil {
					t.Errorf("%s failed: %v", sql, err)
				}
			}
		})
		tk.MustExec("set @start = current_timestamp")
		tk.MustExec("alter table t modify column c timestamp not null")
		require.True(t, cleared.Load())
		require.True(t, before.Load())
		require.True(t, after.Load())
		require.NotEmpty(t, persisted.Load())
		tk.MustExec("admin check table t")
		want := "2 " + persisted.Load().(string) + " 1"
		tk.MustQuery("select n, c, c between @start and current_timestamp from t order by id").Check(testkit.Rows(want, want))
	})

	t.Run("UpdateAfterTimestampBackfill", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, c datetime null, n int, key kc(c))")
		tk.MustExec("insert into t values (1, null, 0)")
		tk.MustExec("set @start = current_timestamp")
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		tk2.MustExec("set session sql_mode = 'STRICT_TRANS_TABLES'")
		// A recast using the updating session's clock must be distinguishable from backfill.
		tk2.MustExec("set time_zone = '+08:00'")
		tk2.MustExec("set timestamp = 1234567890")
		var updateErr error
		var fired atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterReorgWorkForModifyColumn", func() {
			if fired.Swap(true) {
				return
			}
			_, updateErr = tk2.Exec("update t set c = null, n = n + 1 where id = 1")
			for _, sql := range []string{"update t set n = 1 where id = 1", "update ignore t set n = 2 where id = 1"} {
				if _, err := tk2.Exec(sql); err != nil {
					t.Errorf("%s failed: %v", sql, err)
				}
			}
		})
		tk.MustExec("alter table t modify column c timestamp not null")
		require.True(t, fired.Load())
		require.EqualError(t, updateErr, "[table:1048]Column 'c' cannot be null")
		tk.MustExec("admin check table t")
		tk.MustQuery("select n, c between @start and current_timestamp from t where id = 1").Check(testkit.Rows("2 1"))
	})
}

func TestModifyColumnIndexReorgAllowsNull(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, c char(20) collate utf8mb4_bin, index idx(c))")
	tk.MustExec("insert into t values (1, 'a')")
	tbl := external.GetTableByName(t, tk, "test", "t")

	var gotTp model.ModifyColumnType
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
		gotTp = tp
	})

	var once sync.Once
	var insertErr error
	var preventNullInsert bool
	var checked bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.TableID != tbl.Meta().ID ||
			job.Type != model.ActionModifyColumn ||
			job.SchemaState != model.StateDeleteOnly {
			return
		}
		once.Do(func() {
			checked = true
			tk2 := testkit.NewTestKit(t, store)
			col := external.GetModifyColumn(t, tk2, "test", "t", "c", false)
			preventNullInsert = mysql.HasPreventNullInsertFlag(col.GetFlag())
			insertErr = tk2.ExecToErr("insert into test.t values (2, null)")
		})
	})

	tk.MustExec("alter table t modify column c varchar(10) collate utf8mb4_bin")
	require.Equal(t, model.ModifyTypeIndexReorg, gotTp)
	require.True(t, checked)
	require.False(t, preventNullInsert)
	require.NoError(t, insertErr)
	tk.MustQuery("select * from t order by id").Check(testkit.Rows("1 a", "2 <nil>"))
	tk.MustExec("admin check table t")
}

func TestConvertBetweenCharAndVarchar(t *testing.T) {
	original := collate.NewCollationEnabled()
	t.Cleanup(func() { collate.SetNewCollationEnabledForTest(original) })

	for _, newCollation := range []bool{false, true} {
		collate.SetNewCollationEnabledForTest(newCollation)
		for _, varcharType := range []byte{mysql.TypeVarchar, mysql.TypeVarString} {
			require.True(t, ddl.ConvertBetweenCharAndVarchar(varcharType, mysql.TypeString))
			require.Equal(t, newCollation, ddl.ConvertBetweenCharAndVarchar(mysql.TypeString, varcharType))
		}
		require.False(t, ddl.ConvertBetweenCharAndVarchar(mysql.TypeLong, mysql.TypeString))
	}
}

func TestGetModifyColumnType(t *testing.T) {
	type testCase struct {
		beforeType string
		afterType  string
		index      bool
		tp         model.ModifyColumnType
	}

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	for _, tc := range []struct {
		source, target, value, wantHex string
		wantType                       model.ModifyColumnType
	}{
		{"tinytext", "char(255)", "'a '", "61", model.ModifyTypeReorg},
		{"tinyblob", "binary(255)", "'a'", "61" + strings.Repeat("00", 254), model.ModifyTypeReorg},
		{"binary(4)", "binary(4)", "'a'", "61000000", model.ModifyTypeNoReorg},
	} {
		t.Run(tc.source+" to "+tc.target, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table padding (c " + tc.source + ")")
			defer tk.MustExec("drop table padding")
			tk.MustExec("insert into padding values (" + tc.value + ")")
			var gotType model.ModifyColumnType
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
				gotType = tp
			})
			tk.MustExec("alter table padding modify c " + tc.target)
			require.Equal(t, tc.wantType, gotType)
			tk.MustExec("insert into padding values (" + tc.value + ")")
			tk.MustQuery("select hex(c) from padding").Check(testkit.Rows(tc.wantHex, tc.wantHex))
		})
	}

	tcs := []testCase{
		// integer
		{
			beforeType: "int",
			afterType:  "bigint",
			tp:         model.ModifyTypeNoReorg,
		},
		{
			beforeType: "bigint",
			afterType:  "int",
			tp:         model.ModifyTypeNoReorgWithCheck,
		},
		{
			beforeType: "bigint",
			afterType:  "int",
			index:      true,
			tp:         model.ModifyTypeNoReorgWithCheck,
		},
		{
			beforeType: "bigint",
			afterType:  "bigint unsigned",
			tp:         model.ModifyTypeReorg,
		},
		{
			beforeType: "bigint",
			afterType:  "bigint unsigned",
			index:      true,
			tp:         model.ModifyTypeReorg,
		},
		{
			beforeType: "int unsigned",
			afterType:  "bigint",
			tp:         model.ModifyTypeReorg,
		},
		{
			beforeType: "int unsigned",
			afterType:  "bigint",
			index:      true,
			tp:         model.ModifyTypeReorg,
		},
		// floating point
		{
			beforeType: "float(5,2)",
			afterType:  "float(6,4)",
			index:      true,
			tp:         model.ModifyTypeReorg,
		},
		{
			beforeType: "double(5,2)",
			afterType:  "double(7,4)",
			tp:         model.ModifyTypeNoReorg,
		},
		{
			beforeType: "double",
			afterType:  "double(25,2)",
			tp:         model.ModifyTypeReorg,
		},
		// string
		{
			beforeType: "char(10)",
			afterType:  "char(20)",
			tp:         model.ModifyTypeNoReorg,
		},
		{
			beforeType: "char(20)",
			afterType:  "char(10)",
			tp:         model.ModifyTypeNoReorgWithCheck,
		},
		{
			beforeType: "char(20) collate utf8mb4_bin",
			afterType:  "char(10) collate utf8mb4_bin",
			index:      true,
			tp:         model.ModifyTypeNoReorgWithCheck,
		},
		{
			beforeType: "char(20) collate utf8mb4_general_ci",
			afterType:  "char(10) collate utf8mb4_general_ci",
			index:      true,
			tp:         model.ModifyTypeNoReorgWithCheck,
		},
		{
			beforeType: "char(10)",
			afterType:  "varchar(20)",
			tp:         model.ModifyTypeNoReorg,
		},
		{
			beforeType: "char(20)",
			afterType:  "varchar(10)",
			tp:         model.ModifyTypeNoReorgWithCheck,
		},
		{
			beforeType: "char(20) collate utf8mb4_bin",
			afterType:  "varchar(10) collate utf8mb4_bin",
			index:      true,
			tp:         model.ModifyTypeIndexReorg,
		},
		{
			beforeType: "char(20) collate utf8mb4_general_ci",
			afterType:  "varchar(10) collate utf8mb4_general_ci",
			index:      true,
			tp:         model.ModifyTypeNoReorgWithCheck,
		},
		{
			beforeType: "varchar(10)",
			afterType:  "varchar(20)",
			tp:         model.ModifyTypeNoReorg,
		},
		{
			beforeType: "varchar(20)",
			afterType:  "varchar(10)",
			tp:         model.ModifyTypeNoReorgWithCheck,
		},
		{
			beforeType: "varchar(20) collate utf8mb4_bin",
			afterType:  "varchar(10) collate utf8mb4_bin",
			index:      true,
			tp:         model.ModifyTypeNoReorgWithCheck,
		},
		{
			beforeType: "varchar(20) collate utf8mb4_general_ci",
			afterType:  "varchar(10) collate utf8mb4_general_ci",
			index:      true,
			tp:         model.ModifyTypeNoReorgWithCheck,
		},
		{
			beforeType: "varchar(10)",
			afterType:  "char(20)",
			tp:         model.ModifyTypeNoReorgWithCheck,
		},
		{
			beforeType: "varchar(20)",
			afterType:  "char(10)",
			tp:         model.ModifyTypeNoReorgWithCheck,
		},
		{
			beforeType: "varchar(20) collate utf8mb4_bin",
			afterType:  "char(10) collate utf8mb4_bin",
			index:      true,
			tp:         model.ModifyTypeIndexReorg,
		},
		{
			beforeType: "varchar(20) collate utf8mb4_general_ci",
			afterType:  "char(10) collate utf8mb4_general_ci",
			index:      true,
			tp:         model.ModifyTypeNoReorgWithCheck,
		},
		// different collation
		{
			beforeType: "char(20) collate utf8mb4_bin",
			afterType:  "varchar(10) collate utf8_unicode_ci",
			index:      true,
			tp:         model.ModifyTypeReorg,
		},
		{
			beforeType: "char(20) collate utf8_unicode_ci",
			afterType:  "varchar(10) collate utf8mb4_bin",
			index:      true,
			tp:         model.ModifyTypeReorg,
		},
		{
			beforeType: "varchar(20) collate utf8mb4_bin",
			afterType:  "char(10) collate utf8_unicode_ci",
			index:      true,
			tp:         model.ModifyTypeReorg,
		},
		{
			beforeType: "varchar(20) collate utf8_unicode_ci",
			afterType:  "char(10) collate utf8mb4_bin",
			index:      true,
			tp:         model.ModifyTypeReorg,
		},
	}

	var gotTp model.ModifyColumnType
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
		gotTp = tp
	})

	runSingle := func(t *testing.T, tc testCase) {
		tk.MustExec("drop table if exists t")
		indexPart := ""
		if tc.index {
			indexPart = ", index idx_a(a), primary key(p1, p2)"
		}
		tk.MustExec(fmt.Sprintf("create table t (p1 int, p2 int, a %s%s)", tc.beforeType, indexPart))
		tk.MustExec("insert into t values (1, 1, '1'), (2, 2, '2'), (3, 3, '3')")
		tk.MustExec(fmt.Sprintf("alter table t modify column a %s", tc.afterType))
		tk.MustExec("insert into t values (4, 4, '4'), (5, 5, '5'), (6, 6, '6 ')")
		tk.MustExec("admin check table t")
		require.Equal(t, tc.tp, gotTp, "before type: %s, after type: %s", tc.beforeType, tc.afterType)
	}

	tk.MustExec("set sql_mode='STRICT_ALL_TABLES'")
	tk.MustExec("create table d (v double(5,2))")
	tk.MustExec("insert into d values (123.45)")
	tk.MustGetErrCode("alter table d modify v double(5,4)", mysql.ErrDataOutOfRange)
	tk.MustQuery("select v from d").Check(testkit.Rows("123.45"))

	for _, tc := range tcs {
		runSingle(t, tc)
	}

	tcsNonStrict := []testCase{
		{
			beforeType: "bigint",
			afterType:  "int",
			tp:         model.ModifyTypeReorg,
		},
		{
			beforeType: "char(20)",
			afterType:  "char(10)",
			tp:         model.ModifyTypeReorg,
		},
		{
			beforeType: "varchar(20)",
			afterType:  "varchar(10)",
			tp:         model.ModifyTypeReorg,
		},
		{
			beforeType: "char(20)",
			afterType:  "varchar(10)",
			tp:         model.ModifyTypeReorg,
		},
		{
			beforeType: "varchar(20)",
			afterType:  "char(10)",
			tp:         model.ModifyTypeReorg,
		},
	}

	tk.MustExec("set sql_mode=''")
	tk.MustExec("alter table d modify v double(5,4)")
	tk.MustQuery("select v from d").Check(testkit.Rows("9.9999"))
	for _, tc := range tcsNonStrict {
		runSingle(t, tc)
	}
}

func TestMultiSchemaModifyColumnWithIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(c1 bigint, c2 bigint, index i1(c1, c2), index i2(c1))")

	oldTblInfo := external.GetTableByName(t, tk, "test", "t").Meta()
	tk.MustExec("alter table t modify column c1 int, modify column c2 int")
	newTblInfo := external.GetTableByName(t, tk, "test", "t").Meta()

	require.Equal(t, len(oldTblInfo.Indices), len(newTblInfo.Indices))
	for i, oldIdx := range oldTblInfo.Indices {
		newIdx := newTblInfo.Indices[i]
		require.Equal(t, oldIdx.Name, newIdx.Name)
		require.Equal(t, len(oldIdx.Columns), len(newIdx.Columns))
		for j := range oldIdx.Columns {
			require.Equal(t, oldIdx.Columns[j].Name, newIdx.Columns[j].Name)
			require.Equal(t, oldIdx.Columns[j].Offset, newIdx.Columns[j].Offset)
		}
	}

	// multi schema change with rename index
	tk.MustExec("drop table t")
	tk.MustExec("create table t(c1 bigint, c2 bigint, index i1(c1, c2), index i2(c1))")
	tk.MustExec("alter table t modify column c1 int, rename index i1 to new1, rename index i2 to new2, modify column c2 int")
	newTblInfo = external.GetTableByName(t, tk, "test", "t").Meta()
	require.Equal(t, 2, len(newTblInfo.Indices))
	require.Equal(t, "new1", newTblInfo.Indices[0].Name.L)
	require.Equal(t, "new2", newTblInfo.Indices[1].Name.L)
}

func TestParallelAlterTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	ctx := context.Background()
	var wg util.WaitGroupWrapper

	checkParallelDDL := func(t *testing.T, createSQL, firstSQL, secondSQL string) (err1, err2 error) {
		var (
			submitted     = make(chan struct{}, 16)
			startSchedule = make(chan struct{})
		)

		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec(createSQL)

		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeLoadAndDeliverJobs", func() {
			<-startSchedule
		})

		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterGetJobFromLimitCh", func(ch chan *ddl.JobWrapper) {
			submitted <- struct{}{}
		})
		wg.Run(func() {
			tk1 := testkit.NewTestKit(t, store)
			tk1.MustExec("use test")
			_, err1 = tk1.Exec(firstSQL)
		})
		wg.Run(func() {
			// wait until first ddl is submitted
			<-submitted
			tk1 := testkit.NewTestKit(t, store)
			tk1.MustExec("use test")
			_, err2 = tk1.Exec(secondSQL)
		})
		require.Eventually(t, func() bool {
			gotJobs, err := ddl.GetAllDDLJobs(ctx, tk.Session())
			require.NoError(t, err)
			return len(gotJobs) == 2
		}, 10*time.Second, 100*time.Millisecond)

		close(startSchedule)
		wg.Wait()
		return
	}

	t.Run("modify column then add index", func(t *testing.T) {
		err1, err2 := checkParallelDDL(t,
			"create table t(id int, c1 char(16))",
			"alter table t modify column c1 text(255)",
			"alter table t add index idx_c1(c1)",
		)
		require.NoError(t, err1)
		require.Error(t, err2)
	})

	t.Run("add index then modify column", func(t *testing.T) {
		err1, err2 := checkParallelDDL(t,
			"create table t(id int, c1 char(16))",
			"alter table t add index idx_c1(c1)",
			"alter table t modify column c1 text(255)",
		)
		require.NoError(t, err1)
		require.Error(t, err2)
	})

	t.Run("add primary key then modify column", func(t *testing.T) {
		err1, err2 := checkParallelDDL(t,
			"create table t(a int)",
			"alter table t add primary key(a) nonclustered",
			"alter table t modify column a bigint",
		)
		require.NoError(t, err1)
		require.NoError(t, err2)

		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustQuery("select data_type, column_key, is_nullable from information_schema.columns " +
			"where table_schema = 'test' and table_name = 't' and column_name = 'a'").Check(testkit.Rows("bigint PRI NO"))
		tk.MustExec("admin check table t")
	})

	t.Run("add index with prefix length then modify column", func(t *testing.T) {
		err1, err2 := checkParallelDDL(t,
			"create table t(id int, c1 char(16))",
			"alter table t add index idx_c1(c1(10))",
			"alter table t modify column c1 text(255)",
		)
		require.NoError(t, err1)
		require.NoError(t, err2)
	})

	t.Run("modify column then add index with prefix length", func(t *testing.T) {
		err1, err2 := checkParallelDDL(t,
			"create table t(id int, c1 char(16))",
			"alter table t modify column c1 text(255)",
			"alter table t add index idx_c1(c1(10))",
		)
		require.NoError(t, err1)
		require.NoError(t, err2)
	})
}

// > This test cover the scenarios of modifying integer column types. From signed/unsigned aspect here are 4 kinds
//
//	of changes: 1. signed to signed  2. signed to unsigned 3. unsigned to unsigned  4. unsigned to signed
//
// > For each kind of change, we test the combinations of old and new integer types by different byte size,
//
//			e.g. For 1. signed to signed, we test
//				bigint -> int, mediumint, smallint, tinyint,
//				int -> mediumint, smallint, tinyint,
//	 			mediumint -> smallint, tinyint,
//				smallint -> tinyint
//
// > And for each combination, we test the values that are expected to fail and expected to succeed.
func TestModifyIntegerColumn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	var reorgType model.ModifyColumnType
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
		reorgType = tp
	})

	maxMinSignedVal := map[string][]int{
		"bigint":    {math.MaxInt64, math.MinInt64},
		"int":       {math.MaxInt32, math.MinInt32},
		"mediumint": {1<<23 - 1, -1 << 23},
		"smallint":  {math.MaxInt16, math.MinInt16},
		"tinyint":   {math.MaxInt8, math.MinInt8},
	}

	maxMinUnsignedVal := map[string][]uint{
		"bigint unsigned":    {math.MaxUint64, 0},
		"int unsigned":       {math.MaxUint32, 0},
		"mediumint unsigned": {1<<24 - 1, 0},
		"smallint unsigned":  {math.MaxUint16, 0},
		"tinyint unsigned":   {math.MaxUint8, 0},
	}

	failedValue := func(insertVal []string, newColTp string) {
		for _, val := range insertVal {
			tk.MustExec(fmt.Sprintf("insert into t values(%s)", val))
			err := tk.ExecToErr(fmt.Sprintf("alter table t modify column a %s", newColTp))
			require.True(t, strings.Contains(err.Error(), "Data truncated for column 'a'") || strings.Contains(err.Error(), "overflow"))
			tk.MustExec("delete from t")
		}
	}

	successValue := func(insertVal string, newColTp string, expectReorgTp model.ModifyColumnType) {
		tk.MustExec(fmt.Sprintf("insert into t values %s", insertVal))
		tk.MustExec(fmt.Sprintf("alter table t modify column a %s", newColTp))
		require.Equal(t, expectReorgTp, reorgType)
	}

	signed2Signed := func(oldColTp, newColTp string, expectReorgTp model.ModifyColumnType) {
		maxValOfNewCol, minValOfNewCol := maxMinSignedVal[newColTp][0], maxMinSignedVal[newColTp][1]
		maxValOfOldCol, minValOfOldCol := maxMinSignedVal[oldColTp][0], maxMinSignedVal[oldColTp][1]
		tk.MustExec("drop table if exists t")
		tk.MustExec(fmt.Sprintf("create table t(a %s)", oldColTp))

		// [maxValOfNewCol+1, maxValOfOldCol] fail
		failedValue([]string{
			fmt.Sprintf("%d", maxValOfNewCol+1),
			fmt.Sprintf("%d", maxValOfOldCol),
		}, newColTp)

		// [minValOfOldCol, minValOfNewCol-1] fail
		failedValue([]string{
			fmt.Sprintf("%d", minValOfNewCol-1),
			fmt.Sprintf("%d", minValOfOldCol),
		}, newColTp)

		// [maxValOfNewCol, minValOfNewCol] pass
		successValue(fmt.Sprintf("(%d), (%d), (0)", maxValOfNewCol, minValOfNewCol), newColTp, expectReorgTp)
	}

	unsigned2Unsigned := func(oldColTp, newColTp string, expectReorgTp model.ModifyColumnType) {
		maxValOfNewCol, minValOfNewCol := maxMinUnsignedVal[newColTp][0], maxMinUnsignedVal[newColTp][1]
		maxValOfOldCol := maxMinUnsignedVal[oldColTp][0]
		tk.MustExec("drop table if exists t")
		tk.MustExec(fmt.Sprintf("create table t(a %s)", oldColTp))

		// [maxValOfNewCol+1, maxValOfOldCol] fail
		failedValue([]string{
			fmt.Sprintf("%d", maxValOfNewCol+1),
			fmt.Sprintf("%d", maxValOfOldCol),
		}, newColTp)

		// [0, maxValOfNewCol] pass
		successValue(fmt.Sprintf("(%d), (%d), (1)", maxValOfNewCol, minValOfNewCol), newColTp, expectReorgTp)
	}

	signed2Unsigned := func(oldColTp, newColTp string, expectReorgTp model.ModifyColumnType, oldColIdx, newColIdx int) {
		maxValOfOldCol, minValOfOldCol := maxMinSignedVal[oldColTp][0], maxMinSignedVal[oldColTp][1]
		maxValOfNewCol := maxMinUnsignedVal[newColTp][0]
		tk.MustExec("drop table if exists t")
		tk.MustExec(fmt.Sprintf("create table t(a %s)", oldColTp))

		// [minValOfOldCol, -1] fail
		failedValue([]string{
			"-1",
			fmt.Sprintf("%d", minValOfOldCol),
		}, newColTp)

		if oldColIdx < newColIdx {
			// [maxValOfNewCol+1, maxValOfOldCol] fail
			failedValue([]string{
				fmt.Sprintf("%d", maxValOfNewCol+1),
				fmt.Sprintf("%d", maxValOfOldCol),
			}, newColTp)
		}

		// [0, min(maxValOfOldCol, maxValOfNewCol)] pass
		successValue(fmt.Sprintf("(%d), (1), (0)", min(uint(maxValOfOldCol), maxValOfNewCol)), newColTp, expectReorgTp)
	}

	unsigned2Signed := func(oldColTp, newColTp string, expectReorgTp model.ModifyColumnType) {
		maxValOfNewCol := maxMinSignedVal[newColTp][0]
		maxValOfOldCol := maxMinUnsignedVal[oldColTp][0]
		tk.MustExec("drop table if exists t")
		tk.MustExec(fmt.Sprintf("create table t(a %s)", oldColTp))

		// [maxValOfNewCol+1, maxValOfOldCol] fail
		failedValue([]string{
			fmt.Sprintf("%d", uint64(maxValOfNewCol)+1),
			fmt.Sprintf("%d", maxValOfOldCol),
		}, newColTp)

		// [0, maxValOfNewCol] pass
		successValue(fmt.Sprintf("(%d), (1), (0)", maxValOfNewCol), newColTp, expectReorgTp)
	}

	signedTp := []string{"bigint", "int", "mediumint", "smallint", "tinyint"}
	unsignedTp := []string{"bigint unsigned", "int unsigned", "mediumint unsigned", "smallint unsigned", "tinyint unsigned"}
	for oldColIdx := range signedTp {
		// 1. signed -> signed
		// bigint -> int, mediumint, smallint, tinyint; int -> mediumint, smallint, tinyint; ...
		for newColIdx := oldColIdx + 1; newColIdx < len(signedTp); newColIdx++ {
			signed2Signed(signedTp[oldColIdx], signedTp[newColIdx], model.ModifyTypeNoReorgWithCheck)
		}
		// 2. signed -> unsigned
		// bigint -> bigint unsigned, int unsigned, mediumint unsigned, smallint unsigned, tinyint unsigned; int -> int unsigned, mediumint unsigned, smallint unsigned, tinyint unsigned; ...
		for newColIdx := range unsignedTp {
			signed2Unsigned(signedTp[oldColIdx], unsignedTp[newColIdx], model.ModifyTypeReorg, oldColIdx, newColIdx)
		}
	}
	for oldColIdx := range unsignedTp {
		// 3. unsigned -> unsigned
		// bigint unsigned -> int unsigned, mediumint unsigned, smallint unsigned, tinyint unsigned; int unsigned -> mediumint unsigned, smallint unsigned, tinyint unsigned; ...
		for newColIdx := oldColIdx + 1; newColIdx < len(unsignedTp); newColIdx++ {
			unsigned2Unsigned(unsignedTp[oldColIdx], unsignedTp[newColIdx], model.ModifyTypeNoReorgWithCheck)
		}
		// 4. unsigned -> signed
		// bigint unsigned -> bigint, int, mediumint, smallint, tinyint; int unsigned -> int, mediumint, smallint, tinyint; ...
		for newColIdx := oldColIdx; newColIdx < len(signedTp); newColIdx++ {
			unsigned2Signed(unsignedTp[oldColIdx], signedTp[newColIdx], model.ModifyTypeReorg)
		}
	}
}

func TestModifyStringColumn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	var reorgType model.ModifyColumnType
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
		reorgType = tp
	})
	type testCase struct {
		oldColTp        string
		newColTp        string
		insertVal       string
		pass            bool
		expectedReorgTp model.ModifyColumnType
	}
	noPaddingStrLen5 := strings.Repeat("a", 5)
	noPaddingStrLen15 := strings.Repeat("a", 15)
	paddingStrLen5 := strings.Repeat("a", 1) + strings.Repeat(" ", 4)
	paddingStrLen15 := strings.Repeat("a", 1) + strings.Repeat(" ", 14)

	cases := []testCase{
		{
			oldColTp:  "char(20)",
			newColTp:  "char(10)",
			insertVal: noPaddingStrLen15,
		},
		{
			oldColTp:  "char(20)",
			newColTp:  "char(10)",
			insertVal: noPaddingStrLen5,
			pass:      true,
		},
		{
			oldColTp:  "varchar(20)",
			newColTp:  "varchar(10)",
			insertVal: noPaddingStrLen15,
		},
		{
			oldColTp:  "varchar(20)",
			newColTp:  "varchar(10)",
			insertVal: noPaddingStrLen5,
			pass:      true,
		},
		{
			oldColTp:  "char(20)",
			newColTp:  "varchar(10)",
			insertVal: noPaddingStrLen15,
		},
		{
			oldColTp:  "char(20)",
			newColTp:  "varchar(10)",
			insertVal: noPaddingStrLen5,
			pass:      true,
		},
		{
			oldColTp:        "varchar(10)",
			newColTp:        "char(20)",
			insertVal:       paddingStrLen5,
			pass:            true,
			expectedReorgTp: model.ModifyTypeReorg,
		},
		{
			oldColTp:  "varchar(10)",
			newColTp:  "char(20)",
			insertVal: noPaddingStrLen5,
			pass:      true,
		},
		{
			oldColTp:        "varchar(20)",
			newColTp:        "char(10)",
			insertVal:       paddingStrLen5,
			pass:            true,
			expectedReorgTp: model.ModifyTypeReorg,
		},
		{
			oldColTp:        "varchar(20)",
			newColTp:        "char(10)",
			insertVal:       paddingStrLen15,
			pass:            true,
			expectedReorgTp: model.ModifyTypeReorg,
		},
		{
			oldColTp:  "varchar(20)",
			newColTp:  "char(10)",
			insertVal: noPaddingStrLen15,
		},
		{
			oldColTp:  "varchar(20)",
			newColTp:  "char(10)",
			insertVal: noPaddingStrLen5,
			pass:      true,
		},
	}

	for _, tc := range cases {
		tk.MustExec("drop table if exists t")
		tk.MustExec(fmt.Sprintf("create table t(a %s)", tc.oldColTp))
		tk.MustExec(fmt.Sprintf("insert into t values('%s')", tc.insertVal))
		err := tk.ExecToErr(fmt.Sprintf("alter table t modify column a %s", tc.newColTp))
		if tc.pass {
			require.Nil(t, err)
			expectedReorgTp := tc.expectedReorgTp
			if tc.expectedReorgTp == model.ModifyTypeNone {
				expectedReorgTp = model.ModifyTypeNoReorgWithCheck
			}
			require.Equal(t, expectedReorgTp, reorgType)
		} else {
			require.Contains(t, err.Error(), "Data truncated for column 'a'")
		}
	}
}

func TestModifyColumnWithDifferentCollation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	runSingleTest := func(t *testing.T, oldColTp, newColTp string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1")
		tk.MustExec(fmt.Sprintf(`
			CREATE TABLE t1 (
			c1 int NOT NULL DEFAULT '1',
			c2 int NOT NULL DEFAULT '1',
			c3 %s,
			PRIMARY KEY (c1, c2),
			KEY i1 (c3)
			) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
		`, oldColTp))

		for i := range 10 {
			tk.MustExec(fmt.Sprintf("insert into t1 (c1, c3) values (%d, 'space%d ')", i, i))
		}

		insertIdx := 32
		deleteIdx := 0
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(_ *model.Job) {
			tk2 := testkit.NewTestKit(t, store)
			tk2.MustExec("use test")
			// Test data consistency for insert/delete check during reorg.
			err := tk2.ExecToErr(fmt.Sprintf("insert into t1 (c1, c3) values ('%d', 'space%d   ')", insertIdx, insertIdx))
			if err != nil {
				// The only possible error is data truncation error during modify column.
				require.Contains(t, err.Error(), "data truncation error during modify column")
			}
			tk2.MustExec(fmt.Sprintf("delete from t1 where c1 = %d", deleteIdx))
			deleteIdx++
			insertIdx++
		})

		tk.MustExec(fmt.Sprintf("alter table t1 modify column c3 %s", newColTp))
		require.True(t, deleteIdx > 0, "failpoint should be triggered")
		tk.MustExec("admin check table t1;")
	}

	var (
		oldTps []string
		newTps []string
	)
	for _, tp := range []string{"char", "varchar"} {
		for _, collation := range []string{"utf8mb4_bin", "utf8_unicode_ci", "utf8mb4_general_ci"} {
			oldTps = append(oldTps, fmt.Sprintf("%s(32) collate %s", tp, collation))
			newTps = append(newTps, fmt.Sprintf("%s(23) collate %s", tp, collation))
		}
	}

	for i, oldColTp := range oldTps {
		for j, newColTp := range newTps {
			if i == j {
				continue
			}
			t.Run(fmt.Sprintf("%s -> %s", oldColTp, newColTp), func(t *testing.T) {
				runSingleTest(t, oldColTp, newColTp)
			})
		}
	}
}

func TestStatsAfterModifyColumn(t *testing.T) {
	type query struct {
		pred string
		idx  string
	}

	type testCase struct {
		caseName        string
		createTableSQL  string
		modifySQL       string
		embeddedAnalyze bool
		checkResult     bool
		queries         []query
	}

	tcs := []testCase{
		{
			// Check stats correctness after modifying column without any reorg
			// We don't add index on b, because these indexes need reorg due to NeedRestoreData changes.
			caseName:        "no reorg without analyze",
			createTableSQL:  "create table t (a bigint, b char(16) collate utf8mb4_bin, index i1(a))",
			modifySQL:       "alter table t modify column a int, modify column b varchar(16) collate utf8mb4_bin",
			embeddedAnalyze: false,
			checkResult:     true,
			queries: []query{
				{"a < 10", "i1"},
				{"a <= 10", ""},
				{"a > 10", "i1"},
				{"a >= 10", ""},
				{"a = 10", "i1"},
				{"a = -1", ""},
				{"b < '10'", ""},
				{"b <= '10'", ""},
				{"b > '10'", ""},
				{"b >= '10'", ""},
				{"b = '10'", ""},
				{"b = 'non-exist'", ""},
			},
		},
		{
			// Only indexes are rewritten.
			// The row data remains the same, so the stats are still valid.
			caseName:        "row and index reorg with analyze",
			createTableSQL:  "create table t (a bigint, b char(16) collate utf8mb4_bin, index i1(a), index i2(b))",
			modifySQL:       "alter table t modify column a int, modify column b varchar(16) collate utf8mb4_bin",
			embeddedAnalyze: true,
			checkResult:     true,
			queries: []query{
				{"a < 10", "i1"},
				{"a <= 10", ""},
				{"a > 10", "i1"},
				{"a >= 10", ""},
				{"a = 10", "i1"},
				{"a = -1", ""},
				{"b < '10'", ""},
				{"b <= '10'", "i2"},
				{"b > '10'", ""},
				{"b >= '10'", "i2"},
				{"b = '10'", ""},
				{"b = 'non-exist'", "i2"},
			},
		},
		{
			// Both row and index reorg happen, but with no embedded analyze.
			// All the stats become invalid, so don't check the results.
			caseName:        "row and index reorg without analyze",
			createTableSQL:  "create table t (a bigint, b char(16) collate utf8mb4_bin, index i1(a), index i2(b))",
			modifySQL:       "alter table t modify column a int unsigned, modify column b varchar(16) collate utf8mb4_general_ci",
			embeddedAnalyze: false,
			checkResult:     false,
			queries: []query{
				{"a < 10", "i1"},
				{"a <= 10", ""},
				{"a > 10", "i1"},
				{"a >= 10", ""},
				{"a = 10", "i1"},
				{"a = -1", ""},
				{"b < '10'", ""},
				{"b <= '10'", "i2"},
				{"b > '10'", ""},
				{"b >= '10'", "i2"},
				{"b = '10'", ""},
				{"b = 'non-exist'", "i2"},
			},
		},
	}

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_stats_update_during_ddl = true;")

	for _, tc := range tcs {
		t.Run(tc.caseName, func(t *testing.T) {
			tk.MustExec("drop table if exists t")
			tk.MustExec(tc.createTableSQL)
			tk.MustExec(fmt.Sprintf("set @@tidb_stats_update_during_ddl = %t", tc.embeddedAnalyze))

			for i := range 128 {
				tk.MustExec(fmt.Sprintf("insert into t values (%d, '%d')", i, i))
			}

			tk.MustExec("analyze table t columns a, b")

			oldRs := make([]string, 0, len(tc.queries))
			for _, q := range tc.queries {
				rs := tk.MustQuery(fmt.Sprintf("explain select * from t use index(%s) where %s", q.idx, q.pred)).Rows()
				oldRs = append(oldRs, rs[0][1].(string))
			}

			tk.MustExec(tc.modifySQL)

			for i, q := range tc.queries {
				rs := tk.MustQuery(fmt.Sprintf("explain select * from t use index(%s) where %s", q.idx, q.pred)).Rows()
				if tc.checkResult {
					require.Equal(t, oldRs[i], rs[0][1].(string), "predicate: %s", tc.queries[i].pred)
				} else {
					// For index selectivity, the stats is missing here.
					if q.idx != "" {
						require.Contains(t, rs[len(rs)-1][len(rs[0])-1], "missing")
					}
				}
			}
		})
	}
}

func TestModifyColumnLoadTableRangeError(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("drop database if exists modifycol;")
	tk.MustExec("create database modifycol;")
	tk.MustExec("use modifycol;")

	// Use a type conversion that definitely requires reorg.
	tk.MustExec("create table t (a int primary key, b int, c int);")
	batchInsert(tk, "t", 0, 100)

	// Simulate transient PD errors (e.g. "All returned regions have no leaders") when splitting table ranges.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/loadTableRangesFromPDErr",
		`1*return("All returned regions have no leaders, limit: 1")`)

	tk.MustExec("alter table t change column b b varchar(16);")
	tk.MustExec("admin check table t;")
}

func TestModifyColumnReorgScheduling(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	distTaskEnabled := vardef.EnableDistTask.Swap(true)
	defer vardef.EnableDistTask.Store(distTaskEnabled)
	fastReorgEnabled := vardef.EnableFastReorg.Swap(true)
	defer vardef.EnableFastReorg.Store(fastReorgEnabled)
	for _, tc := range []struct {
		name      string
		fastReorg bool
		drift     bool
		expectErr error
		expectRow string
		sql       string
	}{
		{"metadata", true, false, nil, "1.23", "alter table t modify column a decimal(10,2)"},
		{"schemaDrift", true, true, nil, "1.23", "alter table t modify column a decimal(10,2)"},
		{"rename", true, false, nil, "1.23", "alter table t rename column a to b"},
		{"metadataDistTaskWithoutFastReorg", false, false, nil, "1.23", "alter table t modify column a decimal(10,2) comment 'new'"},
		{"multiSchemaMetadataDistTaskWithoutFastReorg", false, false, nil, "1.23 <nil>", "alter table t modify column a decimal(10,2) comment 'new', add column b int"},
		{"schemaDriftDistTaskWithoutFastReorg", false, true, dbterror.ErrUnsupportedDistTask, "1.234", "alter table t modify column a decimal(10,2)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			vardef.EnableDistTask.Store(true)
			vardef.EnableFastReorg.Store(tc.fastReorg)
			tk.MustExec("drop table if exists t")
			tk.MustExec("create table t (a decimal(10,2), key(a))")
			tk.MustExec("insert into t values (1.23)")
			// The target initially needs only a metadata change. Complete another
			// DDL after that classification but before this job is submitted.
			initialized := false
			var fastReorg bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeInitReorgMeta", func(m *model.DDLReorgMeta) {
				if initialized {
					return
				}
				initialized = true
				fastReorg = m.IsFastReorg
				if tc.drift {
					vardef.EnableFastReorg.Store(true)
					other := testkit.NewTestKit(t, store)
					other.MustExec("alter table test.t modify column a decimal(12,3)")
					other.MustExec("update test.t set a = 1.234")
					vardef.EnableFastReorg.Store(tc.fastReorg)
				}
			})
			var scheduledForReorg bool
			var gotType model.ModifyColumnType
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if (job.Type == model.ActionModifyColumn || job.Type == model.ActionMultiSchemaChange) && job.SchemaState == model.StateNone {
					// NeedReorg is submission-only; scheduling reads the persisted SQL column.
					other := testkit.NewTestKit(t, store)
					rows := other.MustQuery(fmt.Sprintf("select reorg from mysql.tidb_ddl_job where job_id = %d", job.ID)).Rows()
					scheduledForReorg = rows[0][0] == "1"
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
				gotType = tp
			})
			_, err := tk.Exec(tc.sql)
			if tc.expectErr != nil {
				require.ErrorIs(t, err, tc.expectErr)
			} else {
				require.NoError(t, err)
			}
			rename := tc.name == "rename"
			require.Equal(t, !rename, scheduledForReorg)
			require.Equal(t, !rename && tc.fastReorg, fastReorg)
			if tc.drift {
				require.Equal(t, model.ModifyTypeReorg, gotType)
			} else if rename {
				require.Equal(t, model.ModifyTypeRenameOnly, gotType)
			} else {
				require.Equal(t, model.ModifyTypeNoReorg, gotType)
			}
			tk.MustQuery("select * from t").Check(testkit.Rows(tc.expectRow))
			tk.MustExec("admin check table t")
		})
	}
}

func TestModifyColumnPreserveOriginDefault(t *testing.T) {
	store := testkit.CreateMockStore(t)

	t.Run("varcharToTinyTextValidationOnly", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int)")
		tk.MustExec("insert into t values (1)")
		tk.MustExec("alter table t add column c varchar(255) default 'saved'")

		tblBefore := external.GetTableByName(t, tk, "test", "t")
		colIDBefore := tblBefore.Meta().Columns[1].ID

		var gotType model.ModifyColumnType
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
			gotType = tp
		})
		tk.MustExec("alter table t modify column c tinytext")
		require.Equal(t, model.ModifyTypeNoReorgWithCheck, gotType)

		tblAfter := external.GetTableByName(t, tk, "test", "t")
		require.Equal(t, colIDBefore, tblAfter.Meta().Columns[1].ID)

		tk.MustExec("insert into t (id) values (2)")
		tk.MustQuery("select id, c from t order by id").Check(testkit.Rows("1 saved", "2 <nil>"))
		tk.MustExec("admin check table t")
	})

	t.Run("varcharNarrowingKeepsNullAndValueOriginDefault", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int)")
		tk.MustExec("insert into t values (1)")
		tk.MustExec("alter table t add column c1 varchar(255) default 'saved'")
		tk.MustExec("alter table t add column c2 varchar(255)")

		var gotType model.ModifyColumnType
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
			gotType = tp
		})
		tk.MustExec("alter table t modify column c1 varchar(100)")
		require.Equal(t, model.ModifyTypeNoReorgWithCheck, gotType)
		tk.MustExec("alter table t modify column c2 varchar(100) default 'new'")
		require.Equal(t, model.ModifyTypeNoReorgWithCheck, gotType)

		tk.MustExec("insert into t (id) values (2)")
		tk.MustQuery("select id, c1, c2 from t order by id").Check(testkit.Rows(
			"1 saved <nil>",
			"2 <nil> new",
		))
		tk.MustExec("admin check table t")
	})

	const charSource = "char(10) collate utf8mb4_bin"
	for _, tc := range []struct {
		source, target, wantHex string
		indexed                 bool
		wantType                model.ModifyColumnType
	}{
		{charSource, "varchar(20) collate utf8mb4_bin default 'future'", "7361766564", true, model.ModifyTypeIndexReorg},
		{charSource, "tinytext collate utf8mb4_bin", "7361766564", false, model.ModifyTypeNoReorg},
		{"binary(8)", "varbinary(10) default 'future'", "7361766564200000", true, model.ModifyTypeNoReorg},
	} {
		t.Run(tc.target, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("drop table if exists t")
			tk.MustExec("create table t (id int primary key)")
			tk.MustExec("insert into t values (1)")
			tk.MustExec("alter table t add column c " + tc.source + " default 'saved '")
			tk.MustExec("insert into t values (2, 'saved ')")
			if tc.indexed {
				tk.MustExec("alter table t add index idx(c)")
			}
			var gotType model.ModifyColumnType
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
				gotType = tp
			})
			tk.MustExec("alter table t modify column c " + tc.target)
			require.Equal(t, tc.wantType, gotType)
			want := testkit.Rows("1 "+tc.wantHex, "2 "+tc.wantHex)
			if tc.indexed {
				tk.MustQuery("select id, hex(c) from t force index(idx) order by id").Check(want)
				tk.MustQuery("select id, hex(c) from t ignore index(idx) order by id").Check(want)
				tk.MustExec("insert into t (id) values (3)")
				tk.MustQuery("select c from t where id=3").Check(testkit.Rows("future"))
			} else {
				tk.MustQuery("select id, hex(c) from t order by id").Check(want)
			}
			tk.MustExec("admin check table t")
		})
	}

	for _, tc := range []struct{ source, target string }{
		{"char(4)", "char(0)"},
		{"char(4)", "varchar(0)"},
		{"varchar(4)", "varchar(0)"},
		{"binary(4)", "varbinary(0)"},
		{"varbinary(4)", "varbinary(0)"},
	} {
		t.Run(tc.source+" to "+tc.target, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("drop table if exists t")
			tk.MustExec("create table t (id int primary key)")
			tk.MustExec("insert into t values (1)")
			tk.MustExec("alter table t add c " + tc.source + " default 'a'")
			tk.MustExec("insert into t values (2, 'a')")
			before := tk.MustQuery("select id, hex(c) from t order by id").Rows()
			tk.MustGetErrCode("alter table t modify c "+tc.target, mysql.WarnDataTruncated)
			require.Equal(t, before, tk.MustQuery("select id, hex(c) from t order by id").Rows())
		})
	}

	t.Run("emptyOriginDefaultFitsZeroLength", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key)")
		tk.MustExec("insert into t values (1)")
		tk.MustExec("alter table t add c varchar(4) default ''")
		tk.MustExec("insert into t values (2, ''), (3, null)")
		tk.MustExec("alter table t modify c varchar(0)")
		tk.MustQuery("select id, length(c) from t order by id").Check(testkit.Rows("1 0", "2 0", "3 <nil>"))
	})

	t.Run("widenLegacyZeroLengthColumn", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key)")
		tk.MustExec("insert into t values (1)")
		tk.MustExec("alter table t add c varchar(0)")
		// Older versions could narrow to VARCHAR(0) without updating the origin default.
		info := external.GetTableByName(t, tk, "test", "t").Meta().Clone()
		require.NoError(t, info.Columns[1].SetOriginDefaultValue("a"))
		ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
		require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
			return meta.NewMutator(txn).UpdateTable(info.DBID, info)
		}))
		tk.MustExec("alter table t comment = 'reload'")
		require.Equal(t, "a", external.GetTableByName(t, tk, "test", "t").Meta().Columns[1].GetOriginDefaultValue())
		tk.MustQuery("select length(c) from t where id=1").Check(testkit.Rows("0"))
		tk.MustExec("alter table t modify c varchar(10)")
		tk.MustQuery("select length(c) from t where id=1").Check(testkit.Rows("0"))
	})

	t.Run("emptyTableClearsOutOfRangeOriginDefault", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int)")
		tk.MustExec("alter table t add column c int default 1000")
		tk.MustExec("alter table t modify column c tinyint")

		tblAfter := external.GetTableByName(t, tk, "test", "t")
		require.Nil(t, tblAfter.Meta().Columns[1].GetOriginDefaultValue())
		tk.MustQuery("select * from t").Check(testkit.Rows())
		tk.MustQuery("show warnings").Check(testkit.Rows())
	})
}

func TestModifyColumnResumeLegacyReorgJob(t *testing.T) {
	store := testkit.CreateMockStore(t)

	for _, tc := range []struct {
		name       string
		storedType model.ModifyColumnType
		rollback   bool
	}{
		{"typeNullResume", model.ModifyColumnType(mysql.TypeNull), false},
		{"typeNullRollback", model.ModifyColumnType(mysql.TypeNull), true},
		{"typeNoneResume", model.ModifyTypeNone, false},
		{"typeNoneRollback", model.ModifyTypeNone, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("drop table if exists t")
			tk.MustExec("create table t (a char(10) collate utf8_general_ci, key idx(a))")
			tk.MustExec("insert into t values ('abc')")

			var (
				startedLegacy bool
				rewroteLegacy bool
				hadTempObjs   bool
				gotType       model.ModifyColumnType
			)
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type != model.ActionModifyColumn {
					return
				}
				args, err := model.GetModifyColumnArgs(job)
				require.NoError(t, err)
				// Step 1: simulate a pre-upgrade binary that ran full reorg for
				// indexed CHAR -> VARCHAR and persisted temporary objects.
				if !startedLegacy && job.SchemaState == model.StateNone {
					startedLegacy = true
					args.ModifyColumnType = model.ModifyTypeReorg
					job.FillArgs(args)
					_, err = job.Encode(true)
					require.NoError(t, err)
					return
				}
				// Step 2: simulate resuming that persisted legacy job after upgrade,
				// carrying ModifyTypeNone / mysql.TypeNull alongside ChangingColumn.
				if !rewroteLegacy && job.SchemaState == model.StateDeleteOnly {
					rewroteLegacy = true
					hadTempObjs = args.ChangingColumn != nil
					args.ModifyColumnType = tc.storedType
					job.FillArgs(args)
					_, err = job.Encode(true)
					require.NoError(t, err)
					if tc.rollback {
						job.State = model.JobStateRollingback
					}
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
				if rewroteLegacy {
					gotType = tp
				}
			})

			_, err := tk.Exec("alter table t modify column a varchar(20) collate utf8_general_ci")
			if !tc.rollback {
				require.NoError(t, err)
			}
			require.True(t, rewroteLegacy)
			require.True(t, hadTempObjs)
			require.Equal(t, model.ModifyTypeReorg, gotType)

			tblAfter := external.GetTableByName(t, tk, "test", "t")
			require.Len(t, tblAfter.Meta().Columns, 1)
			require.Len(t, tblAfter.Meta().Indices, 1)
			if tc.rollback {
				require.Equal(t, mysql.TypeString, tblAfter.Meta().Columns[0].GetType())
			} else {
				require.Equal(t, mysql.TypeVarchar, tblAfter.Meta().Columns[0].GetType())
			}
			tk.MustQuery("select a from t").Check(testkit.Rows("abc"))
			tk.MustExec("admin check table t")
		})
	}
}

func TestModifyColumnResumeLegacyReorgStageAfterOwnerChange(t *testing.T) {
	for _, checkpoint := range []struct {
		name           string
		stage          model.ReorgStage
		elementKey     []byte
		multipleIdxs   bool
		restartIndexes bool
		beforeBackfill bool
	}{
		{name: "column", stage: model.ReorgStageModifyColumnUpdateColumn, elementKey: meta.ColumnElementKey},
		{name: "index", stage: model.ReorgStageModifyColumnRecreateIndex, elementKey: meta.IndexElementKey},
		{name: "multipleIndexes", stage: model.ReorgStageModifyColumnRecreateIndex, elementKey: meta.IndexElementKey, multipleIdxs: true, restartIndexes: true},
		{name: "beforeBackfillWithFastReorg", stage: model.ReorgStageModifyColumnUpdateColumn, beforeBackfill: true},
	} {
		t.Run(checkpoint.name, func(t *testing.T) {
			tc := testkit.NewDistExecutionContext(t, 2)
			defer tc.Close()
			admin := testkit.NewTestKit(t, tc.Store)
			writer := testkit.NewTestKit(t, tc.Store)
			admin.MustExec("use test")
			writer.MustExec("use test")
			admin.MustExec("create table t (id int primary key, b varchar(16), key idx(b))")
			if checkpoint.multipleIdxs {
				admin.MustExec("alter table t add index idx2(b, id)")
			}
			var expectedRows []string
			for i := range 10 {
				id := i * 10000
				admin.MustExec("insert into t values (?, ?)", id, fmt.Sprint(id))
				expectedRows = append(expectedRows, fmt.Sprintf("%d %d", id, id))
			}
			admin.MustQuery("split table t between (0) and (100000) regions 10").Check(testkit.Rows("10 1"))

			oldOwner, nextOwner := tc.GetDomain(0), tc.GetDomain(1)
			if !oldOwner.DDL().OwnerManager().IsOwner() {
				oldOwner, nextOwner = nextOwner, oldOwner
			}
			require.True(t, oldOwner.DDL().OwnerManager().IsOwner())

			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeInitReorgMeta", func(m *model.DDLReorgMeta) {
				m.IsFastReorg = false
				m.IsDistReorg = false
				m.Concurrency.Store(1)
			})
			ready := make(chan int64, 1)
			resume := make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			defer release()
			handoff := make(chan struct{})
			progressed := make(chan struct{})
			type scanCheckpoint struct {
				snapshot uint64
				startKey kv.Key
			}
			resumedScan := make(chan scanCheckpoint, 1)
			var initialStartKey kv.Key
			var targetStage atomic.Bool
			var finishedTasks atomic.Int32
			var pause, pauseBackfill, recordInitialScan, recordResumedScan sync.Once
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWritePhysicalTableRecord", func(job *model.Job, startKey kv.Key) {
				if job.Type != model.ActionModifyColumn || job.ReorgMeta.Stage != checkpoint.stage {
					return
				}
				targetStage.Store(true)
				select {
				case <-handoff:
					recordResumedScan.Do(func() {
						resumedScan <- scanCheckpoint{snapshot: job.SnapshotVer, startKey: startKey.Clone()}
					})
				default:
					recordInitialScan.Do(func() { initialStartKey = startKey.Clone() })
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterHandleBackfillTask", func(_ int64) {
				if !checkpoint.beforeBackfill && targetStage.Load() && finishedTasks.Add(1) == 5 {
					// One worker checkpoints every four tasks. Hold the fifth result
					// so the old collector cannot advance the checkpoint after handoff.
					<-resume
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdateReorgMeta", func() {
				if !checkpoint.beforeBackfill && targetStage.Load() {
					pauseBackfill.Do(func() {
						close(progressed)
						<-resume
					})
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
				if job.Type != model.ActionModifyColumn || job.SchemaState != model.StateWriteReorganization || job.ReorgMeta.Stage != checkpoint.stage {
					return
				}
				if !checkpoint.beforeBackfill {
					select {
					case <-progressed:
					default:
						return
					}
				}
				// Pause the scheduler only after it commits the advanced checkpoint's
				// job metadata, so the test can replace it without racing another step.
				pause.Do(func() {
					ready <- job.ID
					<-resume
				})
			})

			ddlCtx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := writer.ExecWithContext(ddlCtx, "alter table t modify column b int")
				done <- err
			}()

			var jobID int64
			select {
			case jobID = <-ready:
			case err := <-done:
				t.Fatalf("DDL finished before the reorg checkpoint: %v", err)
			case <-time.After(30 * time.Second):
				t.Fatal("DDL did not reach the reorg checkpoint")
			}

			data := fmt.Sprint(admin.MustQuery("select job_meta from mysql.tidb_ddl_job where job_id = ?", jobID).Rows()[0][0])
			var jobMeta map[string]json.RawMessage
			require.NoError(t, json.Unmarshal([]byte(data), &jobMeta))
			var reorgMeta map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(jobMeta["reorg_meta"], &reorgMeta))
			require.Equal(t, fmt.Sprint(checkpoint.stage), string(reorgMeta["stage"]))
			delete(reorgMeta, "stage")
			if checkpoint.beforeBackfill {
				// A legacy MODIFY COLUMN sub-job can inherit fast reorg from an
				// ADD INDEX in the same ALTER. Before its first reorg step, it has
				// not yet selected transactional backfill or created a checkpoint.
				reorgMeta["is_fast_reorg"] = json.RawMessage("true")
				delete(reorgMeta, "reorg_tp")
			}
			var err error
			jobMeta["reorg_meta"], err = json.Marshal(reorgMeta)
			require.NoError(t, err)
			encoded, err := json.Marshal(jobMeta)
			require.NoError(t, err)
			var legacyJob model.Job
			require.NoError(t, json.Unmarshal(encoded, &legacyJob))
			require.Equal(t, model.ReorgStageNone, legacyJob.ReorgMeta.Stage)
			element, savedStartKey, savedEndKey, _, err := ddl.NewReorgHandlerForTest(admin.Session()).GetDDLReorgHandle(&legacyJob)
			if checkpoint.beforeBackfill {
				require.Zero(t, legacyJob.SnapshotVer)
				require.Equal(t, model.ReorgTypeNone, legacyJob.ReorgMeta.ReorgTp)
				require.True(t, meta.ErrDDLReorgElementNotExist.Equal(err))
			} else {
				require.NotZero(t, legacyJob.SnapshotVer)
				require.NoError(t, err)
				require.Equal(t, checkpoint.elementKey, element.TypeKey)
				require.Greater(t, savedStartKey.Cmp(initialStartKey), 0, "checkpoint did not advance")
				require.Less(t, savedStartKey.Cmp(savedEndKey), 0, "backfill already finished")
			}
			admin.MustExec("update mysql.tidb_ddl_job set job_meta = ? where job_id = ?", string(encoded), jobID)

			close(handoff)
			tc.TriggerOwnerChange()
			require.Eventually(t, nextOwner.DDL().OwnerManager().IsOwner, 10*time.Second, 10*time.Millisecond)
			release()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(30 * time.Second):
				t.Fatal("DDL did not finish after the legacy job changed owner")
			}
			select {
			case scan := <-resumedScan:
				if checkpoint.restartIndexes {
					require.Greater(t, scan.snapshot, legacyJob.SnapshotVer)
					require.Equal(t, initialStartKey, scan.startKey, "multiple indexes did not restart from the beginning")
				} else if !checkpoint.beforeBackfill {
					require.Equal(t, legacyJob.SnapshotVer, scan.snapshot, "legacy snapshot was reset")
					require.Equal(t, savedStartKey, scan.startKey, "legacy checkpoint was reset")
				}
			default:
				t.Fatal("no backfill scan after owner change")
			}
			admin.MustQuery("select id, b from t order by id").Check(testkit.Rows(expectedRows...))
			admin.MustQuery("select id, b from t force index(idx) order by id").Check(testkit.Rows(expectedRows...))
			if checkpoint.multipleIdxs {
				admin.MustQuery("select id, b from t force index(idx2) order by id").Check(testkit.Rows(expectedRows...))
			}
			admin.MustExec("admin check table t")
		})
	}
}

func TestModifyColumnCheckQuotedIdentifiers(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("drop database if exists `db``1`")
	tk.MustExec("create database `db``1`")
	defer tk.MustExec("drop database if exists `db``1`")
	tk.MustExec("use `db``1`")

	t.Run("varcharToTinyText", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use `db``1`")
		tk.MustExec("drop table if exists `t``1`")
		tk.MustExec("create table `t``1` (`c``1` varchar(255) charset utf8mb4)")
		tk.MustExec("insert into `t``1` values ('ok')")

		var gotType model.ModifyColumnType
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
			gotType = tp
		})
		tk.MustExec("alter table `t``1` modify column `c``1` tinytext charset utf8mb4")
		require.Equal(t, model.ModifyTypeNoReorgWithCheck, gotType)
		tk.MustQuery("select `c``1` from `t``1`").Check(testkit.Rows("ok"))
		tk.MustExec("admin check table `t``1`")

		// Reject values exceeding TINYTEXT's 255-byte limit on quoted identifiers too.
		tk.MustExec("drop table if exists `t``2`")
		tk.MustExec("create table `t``2` (`c``2` varchar(255) charset utf8mb4)")
		tk.MustExec(fmt.Sprintf("insert into `t``2` values ('%s')", strings.Repeat("é", 128)))
		err := tk.ExecToErr("alter table `t``2` modify column `c``2` tinytext charset utf8mb4")
		require.Error(t, err)
		require.Contains(t, err.Error(), "Data truncated")
	})

	t.Run("integerNarrowingAndNotNull", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use `db``1`")
		tk.MustExec("drop table if exists `t``int`")
		tk.MustExec("create table `t``int` (`c``int` int)")
		tk.MustExec("insert into `t``int` values (42)")

		var gotType model.ModifyColumnType
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
			gotType = tp
		})
		tk.MustExec("alter table `t``int` modify column `c``int` tinyint not null")
		require.Equal(t, model.ModifyTypeNoReorgWithCheck, gotType)
		tk.MustQuery("select `c``int` from `t``int`").Check(testkit.Rows("42"))
		tk.MustExec("admin check table `t``int`")
	})
}

type staleUpgradeSyncer struct {
	serverstate.Syncer
	reads  atomic.Int32
	cached atomic.Bool
}

func (s *staleUpgradeSyncer) IsUpgradingState() bool { return s.cached.Load() }

func (s *staleUpgradeSyncer) GetGlobalState(ctx context.Context) (*serverstate.StateInfo, error) {
	s.reads.Add(1)
	return s.Syncer.GetGlobalState(ctx)
}

func TestRenameColumnDuringUpgrade(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	syncer := dom.DDL().StateSyncer()
	normal := serverstate.NewStateInfo(serverstate.StateNormalRunning)
	submitter := &staleUpgradeSyncer{Syncer: syncer}
	ddl.SetExecutorStateSyncerForTest(t, dom.DDL(), submitter)
	tk.MustExec("create table test.t_rename_upgrade (a int)")
	tk.MustExec("create table mysql.t_rename_upgrade (a int)")
	t.Cleanup(func() {
		err := syncer.UpdateGlobalState(context.Background(), normal)
		tk.MustExec("drop table if exists mysql.t_rename_upgrade")
		require.NoError(t, err)
	})

	var submitted atomic.Pointer[model.ModifyColumnType]
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.TableName != "t_rename_upgrade" {
			return
		}
		if job.Type == model.ActionMultiSchemaChange {
			proxy := job.MultiSchemaInfo.SubJobs[0].ToProxyJob(job, 0)
			job = &proxy
		}
		if job.Type != model.ActionModifyColumn {
			return
		}
		args, err := model.GetModifyColumnArgs(job)
		if err != nil {
			t.Errorf("decode modify column args: %v", err)
			return
		}
		modifyType := args.ModifyColumnType
		submitted.CompareAndSwap(nil, &modifyType)
	})

	check := func(sql string, want model.ModifyColumnType, reads int32) {
		t.Helper()
		tk.MustExec(sql)
		got := submitted.Swap(nil)
		require.NotNil(t, got)
		if *got != want {
			t.Errorf("%s: got modify type %v, want %v", sql, *got, want)
		}
		if n := submitter.reads.Swap(0); n != reads {
			t.Errorf("%s: got %d live state reads, want %d", sql, n, reads)
		}
	}

	require.NoError(t, syncer.UpdateGlobalState(t.Context(), serverstate.NewStateInfo(serverstate.StateUpgrading)))
	check("alter table mysql.t_rename_upgrade rename column a to b", model.ModifyTypeNone, 1)
	submitter.cached.Store(true)
	check("alter table mysql.t_rename_upgrade rename column b to c, add column d int", model.ModifyTypeRenameOnly, 0)

	// Resume the user job only after jobsubmit has persisted it during the upgrade.
	var resumed atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted", func() {
		require.NoError(t, syncer.UpdateGlobalState(t.Context(), normal))
		resumed.Store(true)
	})
	check("alter table test.t_rename_upgrade rename column a to b", model.ModifyTypeRenameOnly, 0)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted")
	require.True(t, resumed.Load())

	check("alter table mysql.t_rename_upgrade rename column c to a", model.ModifyTypeRenameOnly, 1)
}

func TestRenameColumnRollbackFinishedArgs(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int)")
	defer model.SetJobVerInUse(model.GetJobVerInUse())

	for _, version := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
		t.Run(version.String(), func(t *testing.T) {
			model.SetJobVerInUse(version)
			var jobID atomic.Int64
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type == model.ActionModifyColumn {
					jobID.Store(job.ID)
					job.State = model.JobStateRollingback
					job.Error = dbterror.ErrCancelledDDLJob
				}
			})
			tk.MustGetErrCode("alter table t rename column a to b", int(dbterror.ErrCancelledDDLJob.Code()))
			finished, err := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
			require.NoError(t, err)
			require.NotNil(t, finished)
			require.Equal(t, version, finished.Version)
			require.Equal(t, model.JobStateRollbackDone, finished.State)
			args, err := model.GetFinishedModifyColumnArgs(finished)
			require.NoError(t, err)
			require.Equal(t, &model.ModifyColumnArgs{}, args)
			require.Equal(t, model.StateNone, finished.SchemaState)
			require.Zero(t, finished.BinlogInfo.SchemaVersion)
			require.NotNil(t, finished.BinlogInfo.TableInfo)
		})
	}
}

func TestRenameColumnAfterConcurrentDDL(t *testing.T) {
	store := testkit.CreateMockStore(t)
	for _, tc := range []struct {
		name, definition, alter, expected string
	}{
		{"widen", "int", "modify column a bigint", "bigint"},
		{"default", "int", "alter column a set default 42", "42"},
		{"charset", "varchar(10) character set utf8", "convert to character set utf8mb4", "utf8mb4"},
		{"reorg", "int", "modify column a varchar(20)", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			other := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			other.MustExec("use test")
			tk.MustExec("drop table if exists t")
			tk.MustExec("create table t(a " + tc.definition + ")")
			tk.MustExec("insert into t values (1)")

			// Queue both jobs against the original schema, then hold the rename
			// until the first DDL and any writes using its new schema finish.
			const rename = "alter table t rename column a to b"
			submitted := make(chan struct{}, 2)
			runFirst, runRename := make(chan struct{}), make(chan struct{})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted", func() { submitted <- struct{}{} })
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Query == rename {
					<-runRename
				} else {
					<-runFirst
				}
			})
			releaseFirst := sync.OnceFunc(func() { close(runFirst) })
			releaseRename := sync.OnceFunc(func() { close(runRename) })
			defer releaseFirst()
			defer releaseRename()
			waitSubmitted := func(done <-chan error) {
				t.Helper()
				select {
				case <-submitted:
				case err := <-done:
					t.Fatalf("DDL returned before submission: %v", err)
				case <-time.After(10 * time.Second):
					t.Fatal("timed out waiting for DDL submission")
				}
			}
			firstDone, renameDone := make(chan error, 1), make(chan error, 1)
			go func() { firstDone <- tk.ExecToErr("alter table t " + tc.alter) }()
			waitSubmitted(firstDone)
			go func() { renameDone <- other.ExecToErr(rename) }()
			waitSubmitted(renameDone)
			releaseFirst()
			require.NoError(t, <-firstDone)
			if tc.name == "widen" {
				tk.MustExec("insert into t values (4294967296)")
			}
			releaseRename()
			err := <-renameDone
			if tc.name == "reorg" {
				require.True(t, dbterror.ErrColumnInChange.Equal(err), "%v", err)
				return
			}
			require.NoError(t, err)
			field := "data_type"
			switch tc.name {
			case "default":
				field = "column_default"
			case "charset":
				field = "character_set_name"
			}
			tk.MustQuery("select " + field + " from information_schema.columns where table_schema='test' and table_name='t' and column_name='b'").Check(testkit.Rows(tc.expected))
			if tc.name == "widen" {
				tk.MustQuery("select b from t order by b").Check(testkit.Rows("1", "4294967296"))
			}
			tk.MustExec("admin check table t")
		})
	}
}
