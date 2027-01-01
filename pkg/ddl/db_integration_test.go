// Copyright 2018 PingCAP, Inc.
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
	"bytes"
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/errors"
	_ "github.com/pingcap/tidb/pkg/autoid_service"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl/schematracker"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/stretchr/testify/require"
)

// TestCreateTableIfNotExistsLike for issue #6879
func TestCreateTableIfNotExistsLike(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("USE test;")

	tk.MustExec("create table ct1(a bigint)")
	tk.MustExec("create table ct(a bigint)")

	// Test duplicate create-table with `LIKE` clause
	tk.MustExec("create table if not exists ct like ct1;")
	warnings := tk.Session().GetSessionVars().StmtCtx.GetWarnings()
	require.GreaterOrEqual(t, len(warnings), 1)
	lastWarn := warnings[len(warnings)-1]
	require.Truef(t, terror.ErrorEqual(infoschema.ErrTableExists, lastWarn.Err), "err %v", lastWarn.Err)
	require.Equal(t, contextutil.WarnLevelNote, lastWarn.Level)

	// Test duplicate create-table without `LIKE` clause
	tk.MustExec("create table if not exists ct(b bigint, c varchar(60));")
	warnings = tk.Session().GetSessionVars().StmtCtx.GetWarnings()
	require.GreaterOrEqual(t, len(warnings), 1)
	lastWarn = warnings[len(warnings)-1]
	require.True(t, terror.ErrorEqual(infoschema.ErrTableExists, lastWarn.Err))
}

// for issue #9910
func TestCreateTableWithKeyWord(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("USE test;")

	_, err := tk.Exec("create table t1(pump varchar(20), drainer varchar(20), node_id varchar(20), node_state varchar(20));")
	require.NoError(t, err)
}

func TestUniqueKeyNullValue(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int primary key, b varchar(255))")

	tk.MustExec("insert into t values(1, NULL)")
	tk.MustExec("insert into t values(2, NULL)")
	tk.MustExec("alter table t add unique index b(b);")
	res := tk.MustQuery("select count(*) from t use index(b);")
	res.Check(testkit.Rows("2"))
	tk.MustExec("admin check table t")
	tk.MustExec("admin check index t b")
}

func TestUniqueKeyNullValueClusterIndex(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("drop database if exists unique_null_val;")
	tk.MustExec("create database unique_null_val;")
	tk.MustExec("use unique_null_val;")
	tk.MustExec("create table t (a varchar(10), b float, c varchar(255), primary key (a, b));")
	tk.MustExec("insert into t values ('1', 1, NULL);")
	tk.MustExec("insert into t values ('2', 2, NULL);")
	tk.MustExec("alter table t add unique index c(c);")
	tk.MustQuery("select count(*) from t use index(c);").Check(testkit.Rows("2"))
	tk.MustExec("admin check table t;")
	tk.MustExec("admin check index t c;")
}

func testMultiSchemaGlobalIndexRollback(t *testing.T) {
	ddlutil.EmulatorGCDisable()
	defer ddlutil.EmulatorGCEnable()

	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table t(p int not null, b int) partition by hash(p) partitions 2")
	tk.MustExec("insert into t values (1,10),(1,20)")
	tbl := external.GetTableByName(t, tk, "test", "t").Meta()
	// gi is the first index allocated by the ALTER.
	indexPrefix := func(id int64) string {
		return fmt.Sprintf("%x", []byte(tablecodec.EncodeTableIndexPrefix(id, tbl.MaxIndexID+1)))
	}
	tk.MustGetErrCode("alter table t add c int not null default 1, add unique index gi(b,c) global, add primary key(p,c) nonclustered", errno.ErrDupEntry)
	partitions := tbl.Partition.Definitions
	tk.MustQuery("select start_key from mysql.gc_delete_range where start_key in (?, ?, ?)", indexPrefix(tbl.ID), indexPrefix(partitions[0].ID), indexPrefix(partitions[1].ID)).
		Check(testkit.Rows(indexPrefix(tbl.ID)))
}

// TestModifyColumnAfterAddIndex Issue 5134
func TestModifyColumnAfterAddIndex(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table city (city VARCHAR(2) KEY);")
	tk.MustExec("alter table city change column city city varchar(50);")
	tk.MustExec(`insert into city values ("abc"), ("abd");`)
}

func TestModifyColumnOldColumnIDNotFound(t *testing.T) {
	jobVersion := model.GetJobVerInUse()
	// Scope the legacy job version so later tests retain their negotiated version.
	t.Run("legacy_job_args", func(t *testing.T) {
		t.Cleanup(func() { model.SetJobVerInUse(jobVersion) })
		store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t (a int, b int);")
		tk.MustExec("insert into t values (1, 1), (2, 2), (3, 3);")
		model.SetJobVerInUse(model.JobVersion1)
		mockOwnerChange := false
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
			if job.Type == model.ActionModifyColumn &&
				job.SchemaState == model.StateWriteReorganization &&
				!mockOwnerChange {
				// Mock the first few phases of this DDL job is executed in old version TiDB.
				model.UpdateJobArgsForTest(job, func(args []any) []any {
					return args[:len(args)-1]
				})
				mockOwnerChange = true
			}
		})
		tk.MustExec("alter table t modify column a varchar(16);")
		require.True(t, mockOwnerChange)
	})
	require.Equal(t, jobVersion, model.GetJobVerInUse())
}

func TestIssue2293(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_issue_2293 (a int)")
	tk.MustGetErrCode("alter table t_issue_2293 add b int not null default 'a'", errno.ErrInvalidDefault)
	tk.MustExec("insert into t_issue_2293 value(1)")
	tk.MustQuery("select * from t_issue_2293").Check(testkit.Rows("1"))
}

func TestIssue19229(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE enumt (type enum('a', 'b') );")
	_, err := tk.Exec("insert into enumt values('xxx');")
	terr := errors.Cause(err).(*terror.Error)
	require.Equal(t, errors.ErrCode(errno.WarnDataTruncated), terr.Code())
	err = tk.ExecToErr("insert into enumt values(-1);")
	terr = errors.Cause(err).(*terror.Error)
	require.Equal(t, errors.ErrCode(errno.WarnDataTruncated), terr.Code())
	tk.MustExec("drop table enumt")

	tk.MustExec("CREATE TABLE sett (type set('a', 'b') );")
	err = tk.ExecToErr("insert into sett values('xxx');")
	terr = errors.Cause(err).(*terror.Error)
	require.Equal(t, errors.ErrCode(errno.WarnDataTruncated), terr.Code())
	err = tk.ExecToErr("insert into sett values(-1);")
	terr = errors.Cause(err).(*terror.Error)
	require.Equal(t, errors.ErrCode(errno.WarnDataTruncated), terr.Code())
	tk.MustExec("drop table sett")
}

func TestIndexLength(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithDDLChecker())

	ddlChecker := dom.DDL().(*schematracker.Checker)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table idx_len(a int(0), b timestamp(0), c datetime(0), d time(0), f float(0), g decimal(0))")
	tk.MustExec("create index idx on idx_len(a)")
	tk.MustExec("alter table idx_len add index idxa(a)")
	tk.MustExec("create index idx1 on idx_len(b)")
	tk.MustExec("alter table idx_len add index idxb(b)")
	tk.MustExec("create index idx2 on idx_len(c)")
	tk.MustExec("alter table idx_len add index idxc(c)")
	tk.MustExec("create index idx3 on idx_len(d)")
	tk.MustExec("alter table idx_len add index idxd(d)")
	tk.MustExec("create index idx4 on idx_len(f)")
	tk.MustExec("alter table idx_len add index idxf(f)")
	tk.MustExec("create index idx5 on idx_len(g)")
	tk.MustExec("alter table idx_len add index idxg(g)")
	tk.MustExec("create table idx_len1(a int(0), b timestamp(0), c datetime(0), d time(0), f float(0), g decimal(0), index(a), index(b), index(c), index(d), index(f), index(g))")

	tk.MustExec("drop table idx_len;")
	// in ddl.CreateTable, a Tp of default values will be filled, so the input Stmt is changed.
	// ddlChecker relies on same Stmt to apply on ddl and SchemaTracker, because Stmt is changed after ddl.CreateTable
	// and Stmt can't be cloned for its private members, we disable the check and write another separate test in
	// dm_tracker_test.go
	ddlChecker.Disable()
	tk.MustExec("create table idx_len(a text, b text charset ascii, c blob, index(a(768)), index (b(3072)), index (c(3072)));")
	tk.MustExec("drop table idx_len;")
	tk.MustExec("create table idx_len(a text, b text charset ascii, c blob);")
	tk.MustExec("alter table idx_len add index (a(768))")
	tk.MustExec("alter table idx_len add index (b(3072))")
	tk.MustExec("alter table idx_len add index (c(3072))")
	tk.MustExec("drop table idx_len;")
}

func TestIssue2858And2717(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create table t_issue_2858_bit (a bit(64) default b'0')")
	tk.MustExec("insert into t_issue_2858_bit value ()")
	tk.MustExec(`insert into t_issue_2858_bit values (100), ('10'), ('\0')`)
	tk.MustQuery("select a+0 from t_issue_2858_bit").Check(testkit.Rows("0", "100", "12592", "0"))
	tk.MustExec(`alter table t_issue_2858_bit alter column a set default '\0'`)

	tk.MustExec("create table t_issue_2858_hex (a int default 0x123)")
	tk.MustExec("insert into t_issue_2858_hex value ()")
	tk.MustExec("insert into t_issue_2858_hex values (123), (0x321)")
	tk.MustQuery("select a from t_issue_2858_hex").Check(testkit.Rows("291", "123", "801"))
	tk.MustExec(`alter table t_issue_2858_hex alter column a set default 0x321`)
}

func TestIssue4432(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create table tx (col bit(10) default 'a')")
	tk.MustExec("insert into tx value ()")
	tk.MustQuery("select * from tx").Check(testkit.Rows("\x00a"))
	tk.MustExec("drop table tx")

	tk.MustExec("create table tx (col bit(10) default 0x61)")
	tk.MustExec("insert into tx value ()")
	tk.MustQuery("select * from tx").Check(testkit.Rows("\x00a"))
	tk.MustExec("drop table tx")

	tk.MustExec("create table tx (col bit(10) default 97)")
	tk.MustExec("insert into tx value ()")
	tk.MustQuery("select * from tx").Check(testkit.Rows("\x00a"))
	tk.MustExec("drop table tx")

	tk.MustExec("create table tx (col bit(10) default 0b1100001)")
	tk.MustExec("insert into tx value ()")
	tk.MustQuery("select * from tx").Check(testkit.Rows("\x00a"))
	tk.MustExec("drop table tx")
}

func TestIssue5092(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithDDLChecker())

	ddlChecker := dom.DDL().(*schematracker.Checker)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create table t_issue_5092 (a int)")
	tk.MustExec("alter table t_issue_5092 add column (b int, c int)")
	tk.MustExec("alter table t_issue_5092 add column if not exists (b int, c int)")
	tk.MustExec("alter table t_issue_5092 add column b1 int after b, add column c1 int after c")
	tk.MustExec("alter table t_issue_5092 add column d int after b, add column e int first, add column f int after c1, add column g int, add column h int first")
	tk.MustQuery("show create table t_issue_5092").Check(testkit.Rows("t_issue_5092 CREATE TABLE `t_issue_5092` (\n" +
		"  `h` int(11) DEFAULT NULL,\n" +
		"  `e` int(11) DEFAULT NULL,\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` int(11) DEFAULT NULL,\n" +
		"  `d` int(11) DEFAULT NULL,\n" +
		"  `b1` int(11) DEFAULT NULL,\n" +
		"  `c` int(11) DEFAULT NULL,\n" +
		"  `c1` int(11) DEFAULT NULL,\n" +
		"  `f` int(11) DEFAULT NULL,\n" +
		"  `g` int(11) DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	// The following two statements are consistent with MariaDB.
	tk.MustGetErrCode("alter table t_issue_5092 add column if not exists d int, add column d int", errno.ErrDupFieldName)
	tk.MustGetErrCode("alter table t_issue_5092 add column dd int, add column if not exists dd int", errno.ErrUnsupportedDDLOperation)

	// in ddl.CreateTable, a Tp of default values will be filled, so the input Stmt is changed.
	// ddlChecker relies on same Stmt to apply on ddl and SchemaTracker, because Stmt is changed after ddl.CreateTable
	// and Stmt can't be cloned for its private members, we disable the check and write another separate test in
	// dm_tracker_test.go
	ddlChecker.Disable()

	tk.MustExec("alter table t_issue_5092 add column if not exists (d int, e int), add column ff text")
	tk.MustExec("alter table t_issue_5092 add column b2 int after b1, add column c2 int first")
	tk.MustQuery("show create table t_issue_5092").Check(testkit.Rows("t_issue_5092 CREATE TABLE `t_issue_5092` (\n" +
		"  `c2` int(11) DEFAULT NULL,\n" +
		"  `h` int(11) DEFAULT NULL,\n" +
		"  `e` int(11) DEFAULT NULL,\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` int(11) DEFAULT NULL,\n" +
		"  `d` int(11) DEFAULT NULL,\n" +
		"  `b1` int(11) DEFAULT NULL,\n" +
		"  `b2` int(11) DEFAULT NULL,\n" +
		"  `c` int(11) DEFAULT NULL,\n" +
		"  `c1` int(11) DEFAULT NULL,\n" +
		"  `f` int(11) DEFAULT NULL,\n" +
		"  `g` int(11) DEFAULT NULL,\n" +
		"  `ff` text DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	ddlChecker.Enable()
	tk.MustExec("drop table t_issue_5092")

	tk.MustExec("create table t_issue_5092 (a int default 1)")
	tk.MustExec("alter table t_issue_5092 add column (b int default 2, c int default 3)")
	tk.MustExec("alter table t_issue_5092 add column b1 int default 22 after b, add column c1 int default 33 after c")
	tk.MustExec("insert into t_issue_5092 value ()")
	tk.MustQuery("select * from t_issue_5092").Check(testkit.Rows("1 2 22 3 33"))
	tk.MustExec("alter table t_issue_5092 add column d int default 4 after c1, add column aa int default 0 first")
	tk.MustQuery("select * from t_issue_5092").Check(testkit.Rows("0 1 2 22 3 33 4"))
	tk.MustQuery("show create table t_issue_5092").Check(testkit.Rows("t_issue_5092 CREATE TABLE `t_issue_5092` (\n" +
		"  `aa` int(11) DEFAULT '0',\n" +
		"  `a` int(11) DEFAULT '1',\n" +
		"  `b` int(11) DEFAULT '2',\n" +
		"  `b1` int(11) DEFAULT '22',\n" +
		"  `c` int(11) DEFAULT '3',\n" +
		"  `c1` int(11) DEFAULT '33',\n" +
		"  `d` int(11) DEFAULT '4'\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustExec("drop table t_issue_5092")

	tk.MustExec("create table t_issue_5092 (a int)")
	tk.MustExec("alter table t_issue_5092 add column (b int, c int)")
	tk.MustExec("alter table t_issue_5092 drop column b,drop column c")
	tk.MustGetErrCode("alter table t_issue_5092 drop column c, drop column c", errno.ErrCantDropFieldOrKey)
	tk.MustExec("alter table t_issue_5092 drop column if exists b,drop column if exists c")
	tk.MustGetErrCode("alter table t_issue_5092 drop column g, drop column d", errno.ErrCantDropFieldOrKey)
	tk.MustExec("drop table t_issue_5092")

	tk.MustExec("create table t_issue_5092 (a int)")
	tk.MustExec("alter table t_issue_5092 add column (b int, c int)")
	tk.MustGetErrCode("alter table t_issue_5092 drop column if exists a, drop column b, drop column c", errno.ErrCantRemoveAllFields)
	tk.MustGetErrCode("alter table t_issue_5092 drop column if exists c, drop column c", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t_issue_5092 drop column c, drop column if exists c", errno.ErrUnsupportedDDLOperation)
	tk.MustExec("drop table t_issue_5092")
}

func TestTableDDLWithTimeType(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustGetErrCode("create table t (a time(7))", errno.ErrTooBigPrecision)
	tk.MustGetErrCode("create table t (a datetime(7))", errno.ErrTooBigPrecision)
	tk.MustGetErrCode("create table t (a timestamp(7))", errno.ErrTooBigPrecision)
	_, err := tk.Exec("create table t (a time(-1))")
	require.Error(t, err)
	tk.MustExec("create table t (a datetime)")
	tk.MustGetErrCode("alter table t add column b time(7)", errno.ErrTooBigPrecision)
	tk.MustGetErrCode("alter table t add column b datetime(7)", errno.ErrTooBigPrecision)
	tk.MustGetErrCode("alter table t add column b timestamp(7)", errno.ErrTooBigPrecision)
	tk.MustGetErrCode("alter table t modify column a time(7)", errno.ErrTooBigPrecision)
	tk.MustGetErrCode("alter table t modify column a datetime(7)", errno.ErrTooBigPrecision)
	tk.MustGetErrCode("alter table t modify column a timestamp(7)", errno.ErrTooBigPrecision)
	tk.MustGetErrCode("alter table t change column a aa time(7)", errno.ErrTooBigPrecision)
	tk.MustGetErrCode("alter table t change column a aa datetime(7)", errno.ErrTooBigPrecision)
	tk.MustGetErrCode("alter table t change column a aa timestamp(7)", errno.ErrTooBigPrecision)
	tk.MustExec("alter table t change column a aa datetime(0)")
	tk.MustExec("drop table t")
}

func TestGeometryColumnNotSupported(t *testing.T) {
	// With the gate off, as in a production build, geometry columns are rejected.
	defer func(enabled bool) { types.GeometryEnabled = enabled }(types.GeometryEnabled)
	types.GeometryEnabled = false
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	for _, tp := range []string{"geometry", "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon", "geometrycollection", "geomcollection"} {
		tk.MustGetErrCode(fmt.Sprintf("create table t (a int, g %s)", tp), errno.ErrNotSupportedYet)
	}
	tk.MustGetErrMsg("create table t (g point not null srid 4326)", "[ddl:1235]This version of TiDB doesn't yet support 'geometry columns'")
	tk.MustGetErrCode("create table t (g point srid 3857)", errno.ErrNotSupportedYet)
	tk.MustGetErrCode("create table t (g geometry as (null) stored srid 0)", errno.ErrNotSupportedYet)
	for _, def := range []string{"1", "'abc'", "x'00'", "(1)"} {
		tk.MustGetErrCode("create table t (g point default "+def+")", errno.ErrNotSupportedYet)
	}
	tk.MustGetErrMsg("create table t (a int srid 4326)", "[ddl:1221]Incorrect usage of SRID and non-geometry column")
	tk.MustGetErrCode("create table t (a varchar(10) not null srid 0)", errno.ErrWrongUsage)
	tk.MustGetErrMsg("create table t (g point not null srid 4326, spatial key sk (g))", "[ddl:8200]SPATIAL index is not supported")

	tk.MustExec("create table t (a int, b int)")
	tk.MustGetErrCode("alter table t add column g point", errno.ErrNotSupportedYet)
	tk.MustGetErrCode("alter table t add column g point not null", errno.ErrNotSupportedYet)
	tk.MustGetErrCode("alter table t add column g geometry srid 4326", errno.ErrNotSupportedYet)
	tk.MustGetErrCode("alter table t add column g geometry srid 3857", errno.ErrNotSupportedYet)
	tk.MustGetErrCode("alter table t add column c int srid 0", errno.ErrWrongUsage)
	tk.MustGetErrCode("alter table t modify column a point", errno.ErrNotSupportedYet)
	tk.MustGetErrCode("alter table t change column a g geomcollection srid 0", errno.ErrNotSupportedYet)
	tk.MustGetErrCode("alter table t modify column a int srid 4326", errno.ErrWrongUsage)
	tk.MustGetErrCode("alter table t change column a c bigint srid 0", errno.ErrWrongUsage)
	tk.MustGetErrCode("alter table t add column c int, modify column b int srid 0", errno.ErrWrongUsage)
	tk.MustGetErrMsg("alter table t add spatial index sk (a)", "[ddl:8200]SPATIAL index is not supported")
	tk.MustGetErrMsg("create spatial index sk on t (a)", "[ddl:8200]SPATIAL index is not supported")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` int(11) DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustExec("drop table t")
}

func TestGeometryColumn(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// SHOW CREATE TABLE prints the SRID attribute after NOT NULL and before DEFAULT, as
	// MySQL does, without MySQL's version comment. The last SRID wins.
	tk.MustExec("create table t (" +
		"c1 geometry, c2 point not null srid 4326, c3 linestring srid 0, c4 polygon comment 'p', " +
		"c5 multipoint, c6 multilinestring, c7 multipolygon, c8 geometrycollection, c9 geomcollection srid 0x10E6, " +
		"c10 geometry srid 4326 srid 0, c11 point srid 0 not null srid 4326, c12 point srid 0 default null comment 'c')")
	createTable := "CREATE TABLE `t` (\n" +
		"  `c1` geometry DEFAULT NULL,\n" +
		"  `c2` point NOT NULL SRID 4326,\n" +
		"  `c3` linestring SRID 0 DEFAULT NULL,\n" +
		"  `c4` polygon DEFAULT NULL COMMENT 'p',\n" +
		"  `c5` multipoint DEFAULT NULL,\n" +
		"  `c6` multilinestring DEFAULT NULL,\n" +
		"  `c7` multipolygon DEFAULT NULL,\n" +
		"  `c8` geomcollection DEFAULT NULL,\n" +
		"  `c9` geomcollection SRID 4326 DEFAULT NULL,\n" +
		"  `c10` geometry SRID 0 DEFAULT NULL,\n" +
		"  `c11` point NOT NULL SRID 4326,\n" +
		"  `c12` point SRID 0 DEFAULT NULL COMMENT 'c'\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	tk.MustQuery("show create table t").Check(testkit.Rows("t " + createTable))
	tk.MustExec("create table t2 like t")
	tk.MustQuery("show create table t2").Check(testkit.Rows("t2 " + strings.Replace(createTable, "`t`", "`t2`", 1)))

	// DESC, SHOW FULL COLUMNS and information_schema.COLUMNS name the subtype, show no
	// charset, collation or character length, and give the SRID as SRS_ID.
	tk.MustQuery("desc t").Check(testkit.Rows(
		"c1 geometry YES  <nil> ",
		"c2 point NO  <nil> ",
		"c3 linestring YES  <nil> ",
		"c4 polygon YES  <nil> ",
		"c5 multipoint YES  <nil> ",
		"c6 multilinestring YES  <nil> ",
		"c7 multipolygon YES  <nil> ",
		"c8 geomcollection YES  <nil> ",
		"c9 geomcollection YES  <nil> ",
		"c10 geometry YES  <nil> ",
		"c11 point NO  <nil> ",
		"c12 point YES  <nil> ",
	))
	tk.MustQuery("show full columns from t where field in ('c2', 'c4', 'c8')").Check(testkit.Rows(
		"c2 point <nil> NO  <nil>  select,insert,update,references ",
		"c4 polygon <nil> YES  <nil>  select,insert,update,references p",
		"c8 geomcollection <nil> YES  <nil>  select,insert,update,references ",
	))
	tk.MustQuery("select column_name, data_type, column_type, character_maximum_length, character_octet_length, " +
		"character_set_name, collation_name, srs_id from information_schema.columns " +
		"where table_schema = 'test' and table_name = 't' order by ordinal_position").Check(testkit.Rows(
		"c1 geometry geometry <nil> <nil> <nil> <nil> <nil>",
		"c2 point point <nil> <nil> <nil> <nil> 4326",
		"c3 linestring linestring <nil> <nil> <nil> <nil> 0",
		"c4 polygon polygon <nil> <nil> <nil> <nil> <nil>",
		"c5 multipoint multipoint <nil> <nil> <nil> <nil> <nil>",
		"c6 multilinestring multilinestring <nil> <nil> <nil> <nil> <nil>",
		"c7 multipolygon multipolygon <nil> <nil> <nil> <nil> <nil>",
		"c8 geomcollection geomcollection <nil> <nil> <nil> <nil> <nil>",
		"c9 geomcollection geomcollection <nil> <nil> <nil> <nil> 4326",
		"c10 geometry geometry <nil> <nil> <nil> <nil> 0",
		"c11 point point <nil> <nil> <nil> <nil> 4326",
		"c12 point point <nil> <nil> <nil> <nil> 0",
	))

	// Unsupported SRIDs and SRID on a non-geometry column are rejected. Only the last SRID
	// is checked; SRID on a non-geometry column is reported first, as in MySQL.
	tk.MustGetErrMsg("create table t3 (g point srid 3857)", "[types:3548]There's no spatial reference system with SRID 3857.")
	err := tk.ExecToErr("create table t3 (g point srid 3857)")
	require.Equal(t, "SR001", terror.ToSQLError(errors.Cause(err).(*terror.Error)).State)
	tk.MustGetErrCode("create table t3 (g point srid 4294967295)", errno.ErrSRSNotFound)
	tk.MustGetErrCode("create table t3 (g point srid 4326 srid 1)", errno.ErrSRSNotFound)
	tk.MustGetErrCode("create table t3 (g point srid 1, a int srid 4326)", errno.ErrWrongUsage)
	tk.MustGetErrCode("create table t3 (a int srid 0)", errno.ErrWrongUsage)
	tk.MustExec("create table t3 (g point srid 1 srid 4326)")
	tk.MustQuery("show create table t3").CheckContain("`g` point SRID 4326 DEFAULT NULL")

	// ALTER TABLE ... ADD COLUMN. A NOT NULL geometry column without a default can't be
	// added, since existing rows would have no value for it; it can be added as NULL and
	// then modified to NOT NULL.
	tk.MustGetErrMsg("alter table t3 add column g2 polygon not null srid 0",
		"[ddl:8200]unsupported add column 'g2' constraint NOT NULL without a default value on a geometry column when altering 'test.t3'")
	tk.MustGetErrCode("alter table t3 add column g2 polygon srid 0, add column g4 point not null", errno.ErrUnsupportedDDLOperation)
	tk.MustExec("alter table t3 add column g2 polygon srid 0, add column g3 geomcollection")
	tk.MustExec("alter table t3 modify column g2 polygon not null srid 0")
	tk.MustQuery("show create table t3").Check(testkit.Rows("t3 CREATE TABLE `t3` (\n" +
		"  `g` point SRID 4326 DEFAULT NULL,\n" +
		"  `g2` polygon NOT NULL SRID 0,\n" +
		"  `g3` geomcollection DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustGetErrCode("alter table t3 add column g4 point srid 3857", errno.ErrSRSNotFound)
	tk.MustGetErrCode("alter table t3 add column g4 point srid 1 srid 4326, add column g5 point srid 4326 srid 1", errno.ErrSRSNotFound)
	tk.MustGetErrCode("alter table t3 add column a int srid 0", errno.ErrWrongUsage)

	// Result set metadata gives geometry columns 0 decimals, as MySQL does.
	for _, tbl := range []string{"t", "t3"} {
		for _, col := range external.GetTableByName(t, tk, "test", tbl).Meta().Columns {
			require.Equal(t, 0, col.GetDecimal(), tbl+"."+col.Name.O)
		}
	}

	// Generated geometry columns are not supported yet. A generated column of another type
	// may read a geometry column.
	for _, ddl := range []string{
		"create table t4 (g point as (null) virtual)",
		"create table t4 (g geometry as (null) stored not null srid 0)",
		"alter table t3 add column h point as (g) virtual",
		"alter table t3 add column h point as (g) virtual not null",
	} {
		tk.MustGetErrMsg(ddl, "[ddl:3106]'Geometry type' is not supported for generated columns.")
	}
	tk.MustExec("alter table t3 add column h int as (g is null) virtual")

	tk.MustGetErrCode("create table pt (a int, g point) partition by key (g) partitions 2", errno.ErrFieldTypeNotAllowedAsPartitionField)
	// EXCHANGE PARTITION needs the same subtype and SRID attribute on both sides.
	tk.MustExec("create table pt (a int, g point srid 4326) partition by hash (a) partitions 2")
	for _, def := range []string{"g geometry srid 4326", "g point", "g point srid 0"} {
		tk.MustExec("create table nt (a int, " + def + ")")
		tk.MustGetErrCode("alter table pt exchange partition p0 with table nt", errno.ErrTablesDifferentMetadata)
		tk.MustExec("drop table nt")
	}
	tk.MustExec("create table nt (a int, g point srid 4326)")
	tk.MustExec("alter table pt exchange partition p0 with table nt")
}

func TestGeometryColumnDefault(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// A literal default is rejected, as for BLOB and JSON; DEFAULT NULL is accepted.
	tk.MustGetErrMsg("create table t (g point default 'x')", "[ddl:1101]BLOB/TEXT/JSON column 'g' can't have a default value")
	tk.MustGetErrCode("create table t (g point default x'00')", errno.ErrBlobCantHaveDefault)
	tk.MustGetErrCode("create table t (g geometry default 0)", errno.ErrBlobCantHaveDefault)
	tk.MustGetErrCode("create table t (g point srid 1 default 'x')", errno.ErrBlobCantHaveDefault)
	// Unlike for BLOB, an empty string is rejected in non-strict SQL mode too, as in MySQL.
	tk.MustExec("set @@sql_mode = ''")
	tk.MustGetErrCode("create table t (g point default '')", errno.ErrBlobCantHaveDefault)
	tk.MustExec("set @@sql_mode = default")

	tk.MustExec("create table t (g point default null, h geometry not null)")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `g` point DEFAULT NULL,\n" +
		"  `h` geometry NOT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustGetErrCode("alter table t alter column g set default 'x'", errno.ErrBlobCantHaveDefault)
	tk.MustGetErrCode("alter table t add column i point default 'x'", errno.ErrBlobCantHaveDefault)
	tk.MustGetErrCode("alter table t modify column g point default 'x'", errno.ErrBlobCantHaveDefault)
	tk.MustExec("alter table t alter column g set default null")
	tk.MustExec("alter table t alter column g drop default")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `g` point,\n" +
		"  `h` geometry NOT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
}

func TestGeometryColumnIndex(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// No index may have a geometry member: MySQL makes any index on a geometry column a
	// spatial index.
	for _, def := range []string{
		"key (g)", "key k (i, g)", "unique key (g)", "primary key (g)", "key (g(10))",
	} {
		tk.MustGetErrMsg("create table t (i int, g point not null srid 4326, "+def+")", "[ddl:8200]SPATIAL index is not supported")
	}
	tk.MustGetErrMsg("create table t (g point not null primary key)", "[ddl:8200]SPATIAL index is not supported")
	tk.MustGetErrMsg("create table t (g point unique)", "[ddl:8200]SPATIAL index is not supported")
	// An expression index returning a geometry gets 3760, as in MySQL.
	tk.MustGetErrMsg("create table t (g point not null, key ((coalesce(g))))", "[ddl:3760]Spatial expression index is not supported")

	tk.MustExec("create table t (i int, g point not null srid 4326)")
	tk.MustGetErrMsg("alter table t add index (g)", "[ddl:8200]SPATIAL index is not supported")
	tk.MustGetErrMsg("alter table t add unique (i, g)", "[ddl:8200]SPATIAL index is not supported")
	tk.MustGetErrMsg("alter table t add primary key (g)", "[ddl:8200]SPATIAL index is not supported")
	tk.MustGetErrMsg("create index k on t (i, g)", "[ddl:8200]SPATIAL index is not supported")
	tk.MustGetErrMsg("create spatial index sk on t (g)", "[ddl:8200]SPATIAL index is not supported")
	tk.MustGetErrMsg("alter table t add spatial index sk (g)", "[ddl:8200]SPATIAL index is not supported")
	tk.MustGetErrCode("alter table t add index ((ifnull(g, g)))", errno.ErrSpatialFunctionalIndex)
}

func TestGeometryColumnModify(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create table t (i int, g point not null srid 4326 comment 'c', h geometry)")
	// MODIFY and CHANGE COLUMN may change the name, the comment, the position, nullability
	// and the default, which leave the stored values alone.
	tk.MustExec("alter table t modify column g point null srid 4326 comment 'c'")
	tk.MustExec("alter table t modify column g point not null srid 4326 comment 'c'")
	tk.MustExec("alter table t change column g g2 point not null srid 4326 comment 'renamed'")
	tk.MustExec("alter table t modify column g2 point not null srid 4326 first")
	tk.MustExec("alter table t modify column h geometry not null comment 'h' after i")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `g2` point NOT NULL SRID 4326,\n" +
		"  `i` int(11) DEFAULT NULL,\n" +
		"  `h` geometry NOT NULL COMMENT 'h'\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustExec("alter table t modify column h geometry null default (rand()) comment 'h'")
	tk.MustQuery("show create table t").CheckContain("`h` geometry DEFAULT (rand()) COMMENT 'h'")
	tk.MustExec("alter table t modify column h geometry default null comment 'h'")
	tk.MustQuery("show create table t").CheckContain("`h` geometry DEFAULT NULL COMMENT 'h'")
	tk.MustExec("alter table t modify column h geometry not null comment 'h'")
	// The type, the subtype and the SRID attribute must stay, even where the change would
	// keep every stored value valid.
	for _, ddl := range []string{
		"alter table t modify column g2 point not null",              // drops the SRID attribute
		"alter table t modify column g2 point not null srid 0",       // changes it
		"alter table t modify column h geometry not null srid 0",     // adds one
		"alter table t modify column g2 geometry not null srid 4326", // widens the subtype
		"alter table t modify column h point not null",               // narrows it
		"alter table t change column h h2 multipoint not null",       // renames and changes it
	} {
		tk.MustGetErrMsg(ddl, "[ddl:8200]Unsupported modify column: a geometry column can only change its name, comment, position, nullability and default")
	}
	tk.MustGetErrMsg("alter table t change column h h geometry as (g2) stored", "[ddl:3106]'Geometry type' is not supported for generated columns.")
	for _, ddl := range []string{
		"alter table t modify column h longblob",
		"alter table t modify column i point",
		"alter table t change column i i2 geometry srid 0",
	} {
		tk.MustGetErrMsg(ddl, "[ddl:8200]Unsupported modify column: can't convert a column to or from a geometry type")
	}
	tk.MustGetErrCode("alter table t modify column g2 point not null srid 3857", errno.ErrSRSNotFound)
	tk.MustGetErrCode("alter table t modify column i int srid 0", errno.ErrWrongUsage)

	// RENAME COLUMN keeps the column as it is.
	tk.MustExec("alter table t rename column g2 to g3")
	tk.MustQuery("show create table t").CheckContain("`g3` point NOT NULL SRID 4326,")
}

// A queued MODIFY is checked again on the column it finds when it runs.
func TestGeometryColumnModifyQueued(t *testing.T) {
	for _, c := range []struct{ col, modify, replacement, want string }{
		{"a int", "alter table tq modify column a bigint", "a point", "`a` point DEFAULT NULL"},
		{"a int", "alter table tq change column a b bigint", "a geometry", "`a` geometry DEFAULT NULL"},
		{"a point srid 4326", "alter table tq modify column a point srid 4326 comment 'c'", "a point", "`a` point DEFAULT NULL"},
	} {
		t.Run(c.modify+" on "+c.replacement, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table tq (id int, " + c.col + ")")
			other := testkit.NewTestKit(t, store)
			other.MustExec("use test")
			prepared, release := make(chan struct{}), make(chan struct{})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitModifyColumnJob", func() { close(prepared); <-release })
			done := make(chan error, 1)
			go func() { done <- other.ExecToErr(c.modify) }()
			<-prepared
			tk.MustExec("alter table tq drop column a")
			tk.MustExec("alter table tq add column " + c.replacement)
			close(release)
			err := <-done
			require.True(t, dbterror.ErrUnsupportedModifyColumn.Equal(err), "%v", err)
			tk.MustQuery("show create table tq").CheckContain(c.want)
		})
	}
}

func TestGeometryGeneratedColumnCastAsJSON(t *testing.T) {
	// No DDL checker: its schema tracker fails on any expression index.
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// CAST(<geometry> AS JSON) computes what ST_AsGeoJSON does, so, as no geometry function
	// is, it is not allowed in a generated column, STORED or VIRTUAL, or in an expression
	// index. The argument is any expression typed GEOMETRY. MySQL 9.7.2 accepts all of them.
	for _, ddl := range []string{
		"create table t (g geometry, j json as (cast(g as json)) virtual)",
		"create table t (g point not null srid 4326, j json as (cast(g as json)) stored not null)",
		"create table t (g geometry, j json as (convert(t.g, json)) stored)",
		"create table t (g geometry, j json as (cast(test.t.g as json)) virtual)",
		"create table t (g geometry, j json as (cast(coalesce(g, g) as json)) virtual)",
		"create table t (g geometry, j int as (json_length(cast(if(g is null, null, g) as json))) stored)",
		"create table t (g geometry, j varchar(200) as (cast(cast(g as json) as char(200))) virtual, key (j))",
	} {
		tk.MustGetErrMsg(ddl, "[ddl:3102]Expression of generated column 'j' contains a disallowed function.")
	}
	tk.MustGetErrMsg("create table t (g geometry, key k ((cast(cast(g as json) as char(100)))))",
		"[ddl:3758]Expression of expression index 'k' contains a disallowed function")

	// ALTER TABLE ... ADD COLUMN and ADD INDEX. A STORED column gets 3102 before the 3106
	// for adding one through ALTER TABLE, as a disallowed function does.
	tk.MustExec("create table t (i int, g geometry, j json)")
	tk.MustGetErrMsg("alter table t add column k json as (cast(g as json)) virtual",
		"[ddl:3102]Expression of generated column 'k' contains a disallowed function.")
	tk.MustGetErrMsg("alter table t add column k json as (cast(g as json)) stored",
		"[ddl:3102]Expression of generated column 'k' contains a disallowed function.")
	tk.MustGetErrMsg("alter table t add column k varchar(200) as (cast(cast(ifnull(g, g) as json) as char(200))) virtual",
		"[ddl:3102]Expression of generated column 'k' contains a disallowed function.")
	tk.MustGetErrMsg("alter table t add index k ((cast(cast(g as json) as char(100))))",
		"[ddl:3758]Expression of expression index 'k' contains a disallowed function")
	tk.MustGetErrMsg("create index k on t ((json_length(cast(g as json))))",
		"[ddl:3758]Expression of expression index 'k' contains a disallowed function")

	// MODIFY and CHANGE COLUMN, of a VIRTUAL, a STORED and an indexed VIRTUAL column. 3102
	// comes before the 3106 for changing a STORED or an indexed column.
	tk.MustExec("create table t2 (i int, g geometry, v json as (cast(i as json)) virtual, " +
		"s json as (cast(i as json)) stored, x varchar(200) as (cast(i as char(200))) virtual, key (x))")
	for _, c := range []struct{ ddl, col string }{
		{"alter table t2 modify column v json as (cast(g as json)) virtual", "v"},
		{"alter table t2 change column v v2 json as (cast(g as json)) virtual", "v2"},
		{"alter table t2 modify column s json as (cast(g as json)) stored", "s"},
		{"alter table t2 change column s s2 json as (cast(g as json)) stored", "s2"},
		{"alter table t2 modify column x varchar(200) as (cast(cast(g as json) as char(200))) virtual", "x"},
	} {
		tk.MustGetErrMsg(c.ddl, "[ddl:3102]Expression of generated column '"+c.col+"' contains a disallowed function.")
	}

	// A cast to JSON of anything else stays allowed, also of a value computed from a
	// geometry column.
	tk.MustExec("create table t3 (g geometry, j json, s varchar(10), k json as (cast(j as json)) virtual, " +
		"l json as (cast(s as json)) stored, m json as (cast(g is null as json)) virtual)")
	tk.MustExec("create table t4 (j json, k json as (cast(j as json)) virtual, key ((cast(cast(j as json) as char(10)))))")
	tk.MustExec("alter table t add column k json as (cast(j as json)) virtual")
	tk.MustExec("alter table t add index ((cast(cast(j as json) as char(10))))")
	tk.MustExec("alter table t2 modify column v json as (cast(i + 1 as json)) virtual")
	tk.MustExec("alter table t2 change column v v2 json as (cast(g is null as json)) virtual")

	// No warnings from the check, as MySQL 9.7.2.
	tk.MustExec("create table t5 (g geometry, j json as (cast(1/0 as json)) virtual)")
	tk.MustQuery("show warnings").Check(testkit.Rows())
}

func TestUpdateMultipleTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (c1 int, c2 int)")
	tk.MustExec("insert t1 values (1, 1), (2, 2)")
	tk.MustExec("create table t2 (c1 int, c2 int)")
	tk.MustExec("insert t2 values (1, 3), (2, 5)")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.SchemaState == model.StateWriteOnly {
			tk2.MustExec("update t1, t2 set t1.c1 = 8, t2.c2 = 10 where t1.c2 = t2.c1")
			tk2.MustQuery("select * from t1").Check(testkit.Rows("8 1", "8 2"))
			tk2.MustQuery("select * from t2").Check(testkit.Rows("1 10", "2 10"))
		}
	})

	tk.MustExec("alter table t1 add column c3 bigint default 9")

	tk.MustQuery("select * from t1").Check(testkit.Rows("8 1 9", "8 2 9"))
}

func TestNullGeneratedColumn(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE `t` (" +
		"`a` int(11) DEFAULT NULL," +
		"`b` int(11) DEFAULT NULL," +
		"`c` int(11) GENERATED ALWAYS AS (`a` + `b`) VIRTUAL," +
		"`h` varchar(10) DEFAULT NULL," +
		"`m` int(11) DEFAULT NULL" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")

	tk.MustExec("insert into t values()")
	tk.MustExec("alter table t add index idx_c(c)")
	tk.MustExec("drop table t")
}

func TestDependedGeneratedColumnPrior2GeneratedColumn(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE `t` (" +
		"`a` int(11) DEFAULT NULL," +
		"`b` int(11) GENERATED ALWAYS AS (`a` + 1) VIRTUAL," +
		"`c` int(11) GENERATED ALWAYS AS (`b` + 1) VIRTUAL" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	// should check unknown column first, then the prior ones.
	sql := "alter table t add column d int as (c + f + 1) first"
	tk.MustGetErrCode(sql, errno.ErrBadField)

	// depended generated column should be prior to generated column self
	sql = "alter table t add column d int as (c+1) first"
	tk.MustGetErrCode(sql, errno.ErrGeneratedColumnNonPrior)

	// correct case
	tk.MustExec("alter table t add column d int as (c+1) after c")

	// check position nil case
	tk.MustExec("alter table t add column(e int as (c+1))")
}

func TestChangingTableCharset(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithDDLChecker())

	ddlChecker := dom.DDL().(*schematracker.Checker)

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("USE test")
	tk.MustExec("create table t(a char(10), index i(a)) charset latin1 collate latin1_bin")

	tk.MustGetErrCode("alter table t charset gbk", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t charset ''", errno.ErrUnknownCharacterSet)

	tk.MustGetErrCode("alter table t charset utf8mb4 collate '' collate utf8mb4_bin;", errno.ErrUnknownCollation)

	tk.MustGetErrCode("alter table t charset utf8 collate latin1_bin", errno.ErrCollationCharsetMismatch)
	tk.MustGetErrCode("alter table t charset utf8 collate utf8mb4_bin;", errno.ErrCollationCharsetMismatch)
	tk.MustGetErrCode("alter table t charset utf8 collate utf8_bin collate utf8mb4_bin collate utf8_bin;", errno.ErrCollationCharsetMismatch)
	tk.MustGetErrCode("alter table t charset utf8", errno.ErrUnsupportedDDLOperation)

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a char(10), index i(a)) charset latin1 collate latin1_bin")
	tk.MustExec("alter table t charset utf8mb4")
	tk.MustExec("admin check table t")

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a char(10), index i(a)) charset latin1 collate latin1_bin")
	tk.MustExec("alter table t charset utf8mb4 collate utf8mb4_bin")
	tk.MustExec("admin check table t")

	tk.MustGetErrCode("alter table t charset latin1 charset utf8 charset utf8mb4 collate utf8_bin;", errno.ErrConflictingDeclarations)

	// Test change column charset when changing table charset.
	tk.MustExec("drop table t;")
	tk.MustExec("create table t(a varchar(10)) charset utf8")
	tk.MustExec("alter table t convert to charset utf8mb4;")
	checkCharset := func(chs, coll string) {
		tbl := external.GetTableByName(t, tk, "test", "t")
		require.NotNil(t, tbl)
		require.Equal(t, chs, tbl.Meta().Charset)
		require.Equal(t, coll, tbl.Meta().Collate)
		for _, col := range tbl.Meta().Columns {
			require.Equal(t, chs, col.GetCharset())
			require.Equal(t, coll, col.GetCollate())
		}
	}
	checkCharset(charset.CharsetUTF8MB4, charset.CollationUTF8MB4)

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a varchar(20), key i(a)) charset=latin1")
	tk.MustGetErrCode("alter table t convert to charset utf8 collate utf8_unicode_ci", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t convert to charset utf8 collate utf8_general_ci", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t convert to charset utf8 collate utf8_bin", errno.ErrUnsupportedDDLOperation)

	// Test when column charset can not convert to the target charset.
	tk.MustExec("drop table t;")
	tk.MustExec("create table t(a varchar(10) character set ascii) charset utf8mb4")
	tk.MustGetErrCode("alter table t convert to charset utf8mb4;", errno.ErrUnsupportedDDLOperation)

	tk.MustExec("drop table t;")
	tk.MustExec("create table t(a varchar(10) character set utf8) charset utf8")
	tk.MustExec("alter table t convert to charset utf8 collate utf8_general_ci;")
	checkCharset(charset.CharsetUTF8, "utf8_general_ci")

	// Test when table charset is equal to target charset but column charset is not equal.
	tk.MustExec("drop table t;")
	tk.MustExec("create table t(a varchar(10) character set utf8) charset utf8mb4")
	tk.MustExec("alter table t convert to charset utf8mb4 collate utf8mb4_general_ci;")
	checkCharset(charset.CharsetUTF8MB4, "utf8mb4_general_ci")

	ddlChecker.Disable()

	// Mock table info with charset is "". Old TiDB maybe create table with charset is "".
	db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	tbl := external.GetTableByName(t, tk, "test", "t")
	tblInfo := tbl.Meta().Clone()
	tblInfo.Charset = ""
	tblInfo.Collate = ""
	updateTableInfo := func(tblInfo *model.TableInfo) {
		ctx := testkit.NewSession(t, store)
		err := sessiontxn.NewTxn(context.Background(), ctx)
		require.NoError(t, err)
		txn, err := ctx.Txn(true)
		require.NoError(t, err)
		mt := meta.NewMutator(txn)

		err = mt.UpdateTable(db.ID, tblInfo)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
	}
	updateTableInfo(tblInfo)

	// check table charset is ""
	tk.MustExec("alter table t add column b varchar(10);") //  load latest schema.
	tbl = external.GetTableByName(t, tk, "test", "t")
	require.NotNil(t, tbl)
	require.Equal(t, "", tbl.Meta().Charset)
	require.Equal(t, "", tbl.Meta().Collate)
	// Test when table charset is "", this for compatibility.
	tk.MustExec("alter table t convert to charset utf8mb4;")
	checkCharset(charset.CharsetUTF8MB4, charset.CollationUTF8MB4)

	// Test when column charset is "".
	tbl = external.GetTableByName(t, tk, "test", "t")
	tblInfo = tbl.Meta().Clone()
	tblInfo.Columns[0].SetCharset("")
	tblInfo.Columns[0].SetCollate("")
	updateTableInfo(tblInfo)
	// check table charset is ""
	tk.MustExec("alter table t drop column b;") //  load latest schema.
	tbl = external.GetTableByName(t, tk, "test", "t")
	require.NotNil(t, tbl)
	require.Equal(t, "", tbl.Meta().Columns[0].GetCharset())
	require.Equal(t, "", tbl.Meta().Columns[0].GetCollate())
	tk.MustExec("alter table t convert to charset utf8mb4;")
	checkCharset(charset.CharsetUTF8MB4, charset.CollationUTF8MB4)

	tk.MustExec("drop table t")

	ddlChecker.Enable()

	tk.MustExec("create table t (a blob) character set utf8;")
	tk.MustExec("alter table t charset=utf8mb4 collate=utf8mb4_bin;")
	tk.MustQuery("show create table t").Check(testkit.RowsWithSep("|",
		"t CREATE TABLE `t` (\n"+
			"  `a` blob DEFAULT NULL\n"+
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin",
	))

	tk.MustExec("drop table t")
	tk.MustExec("create table t(a varchar(5) charset utf8) charset utf8")
	tk.MustExec("alter table t charset utf8mb4")
	tbl = external.GetTableByName(t, tk, "test", "t")
	require.NotNil(t, tbl)
	require.Equal(t, "utf8mb4", tbl.Meta().Charset)
	require.Equal(t, "utf8mb4_bin", tbl.Meta().Collate)
	for _, col := range tbl.Meta().Columns {
		// Column charset and collate should remain unchanged.
		require.Equal(t, "utf8", col.GetCharset())
		require.Equal(t, "utf8_bin", col.GetCollate())
	}

	tk.MustExec("drop table t")
	tk.MustExec("create table t(a varchar(5) charset utf8 collate utf8_unicode_ci) charset utf8 collate utf8_unicode_ci")
	tk.MustExec("alter table t collate utf8_general_ci")
	tbl = external.GetTableByName(t, tk, "test", "t")
	require.NotNil(t, tbl)
	require.Equal(t, "utf8", tbl.Meta().Charset)
	require.Equal(t, "utf8_general_ci", tbl.Meta().Collate)
	for _, col := range tbl.Meta().Columns {
		require.Equal(t, "utf8", col.GetCharset())
		// Column collate should remain unchanged.
		require.Equal(t, "utf8_unicode_ci", col.GetCollate())
	}
}

func TestModifyColumnOption(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test")
	tk.MustExec("use test")

	errMsg := "[ddl:8200]" // unsupported modify column with references
	assertErrCode := func(sql string, errCodeStr string) {
		_, err := tk.Exec(sql)
		require.Error(t, err)
		require.Equal(t, errCodeStr, err.Error()[:len(errCodeStr)])
	}

	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 (b char(1) default null) engine=InnoDB default charset=utf8mb4 collate=utf8mb4_general_ci")
	tk.MustExec("alter table t1 modify column b char(1) character set utf8mb4 collate utf8mb4_general_ci")

	tk.MustExec("drop table t1")
	tk.MustExec("create table t1 (b char(1) collate utf8mb4_general_ci)")
	tk.MustExec("alter table t1 modify b char(1) character set utf8mb4 collate utf8mb4_general_ci")

	tk.MustExec("drop table t1")
	tk.MustExec("drop table if exists t2")
	tk.MustExec("create table t1 (a int(11) default null)")
	tk.MustExec("create table t2 (b char, c int)")
	assertErrCode("alter table t2 modify column c int references t1(a)", errMsg)
	_, err := tk.Exec("alter table t1 change a a varchar(16)")
	require.NoError(t, err)
	tk.MustExec("alter table t1 change a a varchar(10)")
	tk.MustExec("alter table t1 change a a datetime")
	tk.MustExec("alter table t1 change a a int(11) unsigned")
	tk.MustExec("alter table t2 change b b int(11) unsigned")
}

func TestIndexOnMultipleGeneratedColumn(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test")
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int, b int as (a + 1), c int as (b + 1))")
	tk.MustExec("insert into t (a) values (1)")
	tk.MustExec("create index idx on t (c)")
	tk.MustQuery("select * from t where c > 1").Check(testkit.Rows("1 2 3"))
	res := tk.MustQuery("select * from t use index(idx) where c > 1")
	tk.MustQuery("select * from t ignore index(idx) where c > 1").Check(res.Rows())
	tk.MustExec("admin check table t")
}

func TestIndexOnMultipleGeneratedColumn1(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test")
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int, b int as (a + 1), c int as (b + 1), d int as (c + 1))")
	tk.MustExec("insert into t (a) values (1)")
	tk.MustExec("create index idx on t (d)")
	tk.MustQuery("select * from t where d > 2").Check(testkit.Rows("1 2 3 4"))
	res := tk.MustQuery("select * from t use index(idx) where d > 2")
	tk.MustQuery("select * from t ignore index(idx) where d > 2").Check(res.Rows())
	tk.MustExec("admin check table t")
}

func TestIndexOnMultipleGeneratedColumn2(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test")
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a bigint, b decimal as (a+1), c varchar(20) as (b*2), d float as (a*23+b-1+length(c)))")
	tk.MustExec("insert into t (a) values (1)")
	tk.MustExec("create index idx on t (d)")
	tk.MustQuery("select * from t where d > 2").Check(testkit.Rows("1 2 4 25"))
	res := tk.MustQuery("select * from t use index(idx) where d > 2")
	tk.MustQuery("select * from t ignore index(idx) where d > 2").Check(res.Rows())
	tk.MustExec("admin check table t")
}

func TestIndexOnMultipleGeneratedColumn3(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test")
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a varchar(10), b float as (length(a)+123), c varchar(20) as (right(a, 2)), d float as (b+b-7+1-3+3*ASCII(c)))")
	tk.MustExec("insert into t (a) values ('adorable')")
	tk.MustExec("create index idx on t (d)")
	tk.MustQuery("select * from t where d > 2").Check(testkit.Rows("adorable 131 le 577")) // 131+131-7+1-3+3*108
	res := tk.MustQuery("select * from t use index(idx) where d > 2")
	tk.MustQuery("select * from t ignore index(idx) where d > 2").Check(res.Rows())
	tk.MustExec("admin check table t")
}

func TestIndexOnMultipleGeneratedColumn4(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test")
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a bigint, b decimal as (a), c int(10) as (a+b), d float as (a+b+c), e decimal as (a+b+c+d))")
	tk.MustExec("insert into t (a) values (1)")
	tk.MustExec("create index idx on t (d)")
	tk.MustQuery("select * from t where d > 2").Check(testkit.Rows("1 1 2 4 8"))
	res := tk.MustQuery("select * from t use index(idx) where d > 2")
	tk.MustQuery("select * from t ignore index(idx) where d > 2").Check(res.Rows())
	tk.MustExec("admin check table t")
}

func TestIndexOnMultipleGeneratedColumn5(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test")
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a bigint, b bigint as (a+1) virtual, c bigint as (b+1) virtual)")
	tk.MustExec("alter table t add index idx_b(b)")
	tk.MustExec("alter table t add index idx_c(c)")
	tk.MustExec("insert into t(a) values(1)")
	tk.MustExec("alter table t add column(d bigint as (c+1) virtual)")
	tk.MustExec("alter table t add index idx_d(d)")
	tk.MustQuery("select * from t where d > 2").Check(testkit.Rows("1 2 3 4"))
	res := tk.MustQuery("select * from t use index(idx_d) where d > 2")
	tk.MustQuery("select * from t ignore index(idx_d) where d > 2").Check(res.Rows())
	tk.MustExec("admin check table t")
}

func TestCaseInsensitiveCharsetAndCollate(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("create database if not exists test_charset_collate")
	defer tk.MustExec("drop database test_charset_collate")
	tk.MustExec("use test_charset_collate")
	tk.MustExec("create table t(id int) ENGINE=InnoDB DEFAULT CHARSET=UTF8 COLLATE=UTF8_BIN;")
	tk.MustExec("create table t1(id int) ENGINE=InnoDB DEFAULT CHARSET=UTF8 COLLATE=uTF8_BIN;")
	tk.MustExec("create table t2(id int) ENGINE=InnoDB DEFAULT CHARSET=Utf8 COLLATE=utf8_BIN;")
	tk.MustExec("create table t3(id int) ENGINE=InnoDB DEFAULT CHARSET=Utf8mb4 COLLATE=utf8MB4_BIN;")
	tk.MustExec("create table t4(id int) ENGINE=InnoDB DEFAULT CHARSET=Utf8mb4 COLLATE=utf8MB4_general_ci;")

	tk.MustExec("create table t5(a varchar(20)) ENGINE=InnoDB DEFAULT CHARSET=UTF8MB4 COLLATE=UTF8MB4_GENERAL_CI;")
	tk.MustExec("insert into t5 values ('特克斯和凯科斯群岛')")

	db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test_charset_collate"))
	require.True(t, ok)
	tbl := external.GetTableByName(t, tk, "test_charset_collate", "t5")
	tblInfo := tbl.Meta().Clone()
	require.Equal(t, "utf8mb4", tblInfo.Charset)
	require.Equal(t, "utf8mb4", tblInfo.Columns[0].GetCharset())

	tblInfo.Version = model.TableInfoVersion2
	tblInfo.Charset = "UTF8MB4"

	updateTableInfo := func(tblInfo *model.TableInfo) {
		sctx := testkit.NewSession(t, store)
		err := sessiontxn.NewTxn(context.Background(), sctx)
		require.NoError(t, err)
		txn, err := sctx.Txn(true)
		require.NoError(t, err)
		mt := meta.NewMutator(txn)
		require.True(t, ok)
		err = mt.UpdateTable(db.ID, tblInfo)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
	}
	updateTableInfo(tblInfo)
	tk.MustExec("alter table t5 add column b varchar(10);") //  load latest schema.

	tblInfo = external.GetTableByName(t, tk, "test_charset_collate", "t5").Meta()
	require.Equal(t, "utf8mb4", tblInfo.Charset)
	require.Equal(t, "utf8mb4", tblInfo.Columns[0].GetCharset())

	// For model.TableInfoVersion3, it is believed that all charsets / collations are lower-cased, do not do case-convert
	tblInfo = tblInfo.Clone()
	tblInfo.Version = model.TableInfoVersion3
	tblInfo.Charset = "UTF8MB4"
	updateTableInfo(tblInfo)
	tk.MustExec("alter table t5 add column c varchar(10);") //  load latest schema.

	tblInfo = external.GetTableByName(t, tk, "test_charset_collate", "t5").Meta()
	require.Equal(t, "UTF8MB4", tblInfo.Charset)
	require.Equal(t, "utf8mb4", tblInfo.Columns[0].GetCharset())
}

func TestZeroFillCreateTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists abc;")
	tk.MustExec("create table abc(y year, z tinyint(10) zerofill, primary key(y));")
	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("abc"))
	require.NoError(t, err)
	var yearCol, zCol *model.ColumnInfo
	for _, col := range tbl.Meta().Columns {
		if col.Name.String() == "y" {
			yearCol = col
		}
		if col.Name.String() == "z" {
			zCol = col
		}
	}
	require.NotNil(t, yearCol)
	require.Equal(t, mysql.TypeYear, yearCol.GetType())
	require.True(t, mysql.HasUnsignedFlag(yearCol.GetFlag()))

	require.NotNil(t, zCol)
	require.True(t, mysql.HasUnsignedFlag(zCol.GetFlag()))
}

func TestBitDefaultValue(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithDDLChecker())

	ddlChecker := dom.DDL().(*schematracker.Checker)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_bit (c1 bit(10) default 250, c2 int);")
	tk.MustExec("insert into t_bit set c2=1;")
	tk.MustQuery("select bin(c1),c2 from t_bit").Check(testkit.Rows("11111010 1"))
	tk.MustExec("drop table t_bit")

	tk.MustExec("create table t_bit (a int)")
	tk.MustExec("insert into t_bit value (1)")
	tk.MustExec("alter table t_bit add column c bit(16) null default b'1100110111001'")
	tk.MustQuery("select c from t_bit").Check(testkit.Rows("\x19\xb9"))
	tk.MustExec("update t_bit set c = b'11100000000111'")
	tk.MustQuery("select c from t_bit").Check(testkit.Rows("\x38\x07"))
	tk.MustExec("drop table t_bit")

	tk.MustExec("create table t_bit (a int)")
	tk.MustExec("insert into t_bit value (1)")
	tk.MustExec("alter table t_bit add column b bit(1) default b'0';")
	tk.MustExec("alter table t_bit modify column b bit(1) default b'1';")
	tk.MustQuery("select b from t_bit").Check(testkit.Rows("\x00"))
	tk.MustExec("drop table t_bit")

	tk.MustExec("create table t_bit (a bit);")
	tk.MustExec("insert into t_bit values (null);")
	tk.MustQuery("select count(*) from t_bit where a is null;").Check(testkit.Rows("1"))

	tk.MustExec(`create table testalltypes1 (
    field_1 bit default 1,
    field_2 tinyint null default null
	);`)

	// in ddl.CreateTable, a Tp of default values will be filled, so the input Stmt is changed.
	// ddlChecker relies on same Stmt to apply on ddl and SchemaTracker, because Stmt is changed after ddl.CreateTable
	// and Stmt can't be cloned for its private members, we disable the check and write another separate test in
	// dm_tracker_test.go
	ddlChecker.Disable()

	tk.MustExec(`create table testalltypes2 (
    field_1 bit null default null,
    field_2 tinyint null default null,
    field_3 tinyint unsigned null default null,
    field_4 bigint null default null,
    field_5 bigint unsigned null default null,
    field_6 mediumblob null default null,
    field_7 longblob null default null,
    field_8 blob null default null,
    field_9 tinyblob null default null,
    field_10 varbinary(255) null default null,
    field_11 binary(255) null default null,
    field_12 mediumtext null default null,
    field_13 longtext null default null,
    field_14 text null default null,
    field_15 tinytext null default null,
    field_16 char(255) null default null,
    field_17 numeric null default null,
    field_18 decimal null default null,
    field_19 integer null default null,
    field_20 integer unsigned null default null,
    field_21 int null default null,
    field_22 int unsigned null default null,
    field_23 mediumint null default null,
    field_24 mediumint unsigned null default null,
    field_25 smallint null default null,
    field_26 smallint unsigned null default null,
    field_27 float null default null,
    field_28 double null default null,
    field_29 double precision null default null,
    field_30 real null default null,
    field_31 varchar(255) null default null,
    field_32 date null default null,
    field_33 time null default null,
    field_34 datetime null default null,
    field_35 timestamp null default null
	);`)
}

func backgroundExec(s kv.Storage, schema, sql string, done chan error) {
	se, err := session.CreateSession4Test(s)
	if err != nil {
		done <- errors.Trace(err)
		return
	}
	defer se.Close()
	_, err = se.Execute(context.Background(), "use "+schema)
	if err != nil {
		done <- errors.Trace(err)
		return
	}
	_, err = se.Execute(context.Background(), sql)
	done <- errors.Trace(err)
}

func TestCreateTableTooLarge(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	sql := "create table t_too_large ("
	cnt := 3000
	for i := 1; i <= cnt; i++ {
		sql += fmt.Sprintf("a%d double, b%d double, c%d double, d%d double", i, i, i, i)
		if i != cnt {
			sql += ","
		}
	}
	sql += ");"
	tk.MustGetErrCode(sql, errno.ErrTooManyFields)

	originLimit := config.GetGlobalConfig().TableColumnCountLimit
	atomic.StoreUint32(&config.GetGlobalConfig().TableColumnCountLimit, uint32(cnt*4))
	_, err := tk.Exec(sql)
	require.Truef(t, kv.ErrEntryTooLarge.Equal(err), "err:%v", err)
	atomic.StoreUint32(&config.GetGlobalConfig().TableColumnCountLimit, originLimit)
}

func TestChangeColumnPosition(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create table position (a int default 1, b int default 2)")
	tk.MustExec("insert into position value ()")
	tk.MustExec("insert into position values (3,4)")
	tk.MustQuery("select * from position").Check(testkit.Rows("1 2", "3 4"))
	tk.MustExec("alter table position modify column b int first")
	tk.MustQuery("select * from position").Check(testkit.Rows("2 1", "4 3"))
	tk.MustExec("insert into position value ()")
	tk.MustQuery("select * from position").Check(testkit.Rows("2 1", "4 3", "<nil> 1"))

	tk.MustExec("create table position1 (a int, b int, c double, d varchar(5))")
	tk.MustExec(`insert into position1 value (1, 2, 3.14, 'TiDB')`)
	tk.MustExec("alter table position1 modify column d varchar(5) after a")
	tk.MustQuery("select * from position1").Check(testkit.Rows("1 TiDB 2 3.14"))
	tk.MustExec("alter table position1 modify column a int after c")
	tk.MustQuery("select * from position1").Check(testkit.Rows("TiDB 2 3.14 1"))
	tk.MustExec("alter table position1 modify column c double first")
	tk.MustQuery("select * from position1").Check(testkit.Rows("3.14 TiDB 2 1"))
	tk.MustGetErrCode("alter table position1 modify column b int after b", errno.ErrBadField)

	tk.MustExec("create table position2 (a int, b int)")
	tk.MustExec("alter table position2 add index t(a, b)")
	tk.MustExec("alter table position2 modify column b int first")
	tk.MustExec("insert into position2 value (3, 5)")
	tk.MustQuery("select a from position2 where a = 3").Check(testkit.Rows())
	tk.MustExec("alter table position2 change column b c int first")
	tk.MustQuery("select * from position2 where c = 3").Check(testkit.Rows("3 5"))
	tk.MustGetErrCode("alter table position2 change column c b int after c", errno.ErrBadField)

	tk.MustExec("create table position3 (a int default 2)")
	tk.MustExec("alter table position3 modify column a int default 5 first")
	tk.MustExec("insert into position3 value ()")
	tk.MustQuery("select * from position3").Check(testkit.Rows("5"))

	tk.MustExec("create table position4 (a int, b int)")
	tk.MustExec("alter table position4 add index t(b)")
	tk.MustExec("alter table position4 change column b c int first")
	createSQL := tk.MustQuery("show create table position4").Rows()[0][1]
	expectedSQL := []string{
		"CREATE TABLE `position4` (",
		"  `c` int(11) DEFAULT NULL,",
		"  `a` int(11) DEFAULT NULL,",
		"  KEY `t` (`c`)",
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin",
	}
	require.Equal(t, strings.Join(expectedSQL, "\n"), createSQL)
}

func TestAddIndexAfterAddColumn(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create table test_add_index_after_add_col(a int, b int not null default '0')")
	tk.MustExec("insert into test_add_index_after_add_col values(1, 2),(2,2)")
	tk.MustExec("alter table test_add_index_after_add_col add column c int not null default '0'")
	sql := "alter table test_add_index_after_add_col add unique index cc(c) "
	tk.MustGetErrCode(sql, errno.ErrDupEntry)
	sql = "alter table test_add_index_after_add_col add index idx_test(f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13,f14,f15,f16,f17);"
	tk.MustGetErrCode(sql, errno.ErrTooManyKeyParts)
}

func TestResolveCharset(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists resolve_charset")
	tk.MustExec(`CREATE TABLE resolve_charset (a varchar(255) DEFAULT NULL) DEFAULT CHARSET=latin1`)
	ctx := tk.Session()
	is := domain.GetDomain(ctx).InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("resolve_charset"))
	require.NoError(t, err)
	require.Equal(t, "latin1", tbl.Cols()[0].GetCharset())
	tk.MustExec("INSERT INTO resolve_charset VALUES('鰈')")

	tk.MustExec("create database resolve_charset charset binary")
	tk.MustExec("use resolve_charset")
	tk.MustExec(`CREATE TABLE resolve_charset (a varchar(255) DEFAULT NULL) DEFAULT CHARSET=latin1`)

	is = domain.GetDomain(ctx).InfoSchema()
	tbl, err = is.TableByName(context.Background(), ast.NewCIStr("resolve_charset"), ast.NewCIStr("resolve_charset"))
	require.NoError(t, err)
	require.Equal(t, "latin1", tbl.Cols()[0].GetCharset())
	require.Equal(t, "latin1", tbl.Meta().Charset)

	tk.MustExec(`CREATE TABLE resolve_charset1 (a varchar(255) DEFAULT NULL)`)
	is = domain.GetDomain(ctx).InfoSchema()
	tbl, err = is.TableByName(context.Background(), ast.NewCIStr("resolve_charset"), ast.NewCIStr("resolve_charset1"))
	require.NoError(t, err)
	require.Equal(t, "binary", tbl.Cols()[0].GetCharset())
	require.Equal(t, "binary", tbl.Meta().Charset)
}

func TestAddColumnDefaultNow(t *testing.T) {
	// Related Issue: https://github.com/pingcap/tidb/issues/31968
	mockStore := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, mockStore)
	const dateHourLength = len("yyyy-mm-dd hh:")

	tk.MustExec("SET timestamp = 1000")
	tk.MustExec("USE test")
	tk.MustExec("DROP TABLE IF EXISTS t1")
	tk.MustExec("CREATE TABLE t1 ( i INT )")
	tk.MustExec("INSERT INTO t1 VALUES (1)")

	// test datetime
	tk.MustExec("ALTER TABLE t1 ADD COLUMN c4 DATETIME(6) DEFAULT NOW(6) ON UPDATE NOW(6) FIRST")
	tk.MustExec("ALTER TABLE t1 ADD COLUMN c3 DATETIME(6) DEFAULT NOW(6) FIRST")

	// test timestamp
	tk.MustExec("ALTER TABLE t1 ADD COLUMN c2 TIMESTAMP(6) DEFAULT NOW(6) ON UPDATE NOW(6) FIRST")
	tk.MustExec("ALTER TABLE t1 ADD COLUMN c1 TIMESTAMP(6) DEFAULT NOW(6) FIRST")

	tk.MustExec("SET time_zone = 'Europe/Amsterdam'")
	rows := tk.MustQuery("select * from t1").Sort().Rows()
	require.Len(t, rows, 1, "Result should has only 1 row")
	row := rows[0]
	if c3, ok := row[0].(string); ok {
		require.Equal(t, "19", c3[:len("19")], "The datetime should start with '19'")
	}
	if c4, ok := row[1].(string); ok {
		require.Equal(t, "19", c4[:len("19")], "The datetime should start with '19'")
	}

	var amsterdamC1YMDH, shanghaiC1YMDH, amsterdamC1MS, shanghaiC1MS string
	var amsterdamC2YMDH, shanghaiC2YMDH, amsterdamC2MS, shanghaiC2MS string

	if c1, ok := row[0].(string); ok {
		require.Equal(t, "19", c1[:len("19")], "The timestamp should start with '19'")

		amsterdamC1YMDH = c1[:dateHourLength] // YMDH means "yyyy-mm-dd hh"
		amsterdamC1MS = c1[dateHourLength:]   // MS means "mm-ss.fractional"
	}
	if c2, ok := row[1].(string); ok {
		require.Equal(t, "19", c2[:len("19")], "The timestamp should start with '19'")

		amsterdamC2YMDH = c2[:dateHourLength] // YMDH means "yyyy-mm-dd hh"
		amsterdamC2MS = c2[dateHourLength:]   // MS means "mm-ss.fractional"
	}

	tk.MustExec("SET time_zone = 'Asia/Shanghai'")
	rows = tk.MustQuery("select * from t1").Sort().Rows()
	require.Len(t, rows, 1, "Result should has only 1 row")
	row = rows[0]

	if c1, ok := row[0].(string); ok {
		require.Equal(t, "19", c1[:len("19")], "The timestamp should start with '19'")

		shanghaiC1YMDH = c1[:dateHourLength] // YMDH means "yyyy-mm-dd hh"
		shanghaiC1MS = c1[dateHourLength:]   // MS means "mm-ss.fractional"
	}
	if c2, ok := row[1].(string); ok {
		require.Equal(t, "19", c2[:len("19")], "The timestamp should start with '19'")

		shanghaiC2YMDH = c2[:dateHourLength] // YMDH means "yyyy-mm-dd hh"
		shanghaiC2MS = c2[dateHourLength:]   // MS means "mm-ss.fractional"
	}

	require.True(t, amsterdamC1YMDH != shanghaiC1YMDH, "The timestamp before 'hour' should not be equivalent")
	require.True(t, amsterdamC2YMDH != shanghaiC2YMDH, "The timestamp before 'hour' should not be equivalent")
	require.Equal(t, amsterdamC1MS, shanghaiC1MS, "The timestamp after 'hour' should be equivalent")
	require.Equal(t, amsterdamC2MS, shanghaiC2MS, "The timestamp after 'hour' should be equivalent")
}

func TestAlterColumn(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create table test_alter_column (a int default 111, b varchar(8), c varchar(8) not null, d timestamp on update current_timestamp)")
	tk.MustExec("insert into test_alter_column set b = 'a', c = 'aa'")
	tk.MustQuery("select a from test_alter_column").Check(testkit.Rows("111"))
	ctx := tk.Session()
	is := domain.GetDomain(ctx).InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("test_alter_column"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	colA := tblInfo.Columns[0]
	hasNoDefault := mysql.HasNoDefaultValueFlag(colA.GetFlag())
	require.False(t, hasNoDefault)
	tk.MustExec("alter table test_alter_column alter column a set default 222")
	tk.MustExec("insert into test_alter_column set b = 'b', c = 'bb'")
	tk.MustQuery("select a from test_alter_column").Check(testkit.Rows("111", "222"))
	is = domain.GetDomain(ctx).InfoSchema()
	tbl, err = is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("test_alter_column"))
	require.NoError(t, err)
	tblInfo = tbl.Meta()
	colA = tblInfo.Columns[0]
	hasNoDefault = mysql.HasNoDefaultValueFlag(colA.GetFlag())
	require.False(t, hasNoDefault)
	tk.MustExec("alter table test_alter_column alter column b set default null")
	tk.MustExec("insert into test_alter_column set c = 'cc'")
	tk.MustQuery("select b from test_alter_column").Check(testkit.Rows("a", "b", "<nil>"))
	is = domain.GetDomain(ctx).InfoSchema()
	tbl, err = is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("test_alter_column"))
	require.NoError(t, err)
	tblInfo = tbl.Meta()
	colC := tblInfo.Columns[2]
	hasNoDefault = mysql.HasNoDefaultValueFlag(colC.GetFlag())
	require.True(t, hasNoDefault)
	tk.MustExec("alter table test_alter_column alter column c set default 'xx'")
	tk.MustExec("insert into test_alter_column set a = 123")
	tk.MustQuery("select c from test_alter_column").Check(testkit.Rows("aa", "bb", "cc", "xx"))
	is = domain.GetDomain(ctx).InfoSchema()
	tbl, err = is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("test_alter_column"))
	require.NoError(t, err)
	tblInfo = tbl.Meta()
	colC = tblInfo.Columns[2]
	hasNoDefault = mysql.HasNoDefaultValueFlag(colC.GetFlag())
	require.False(t, hasNoDefault)
	tk.MustExec("alter table test_alter_column alter column d set default null")
	tk.MustExec("alter table test_alter_column alter column a drop default")
	tk.MustGetErrCode("insert into test_alter_column set b = 'd', c = 'dd'", errno.ErrNoDefaultForField)
	tk.MustGetErrCode("insert into test_alter_column set a = DEFAULT, b = 'd', c = 'dd'", errno.ErrNoDefaultForField)
	tk.MustGetErrCode("insert into test_alter_column values (DEFAULT, 'd', 'dd', DEFAULT)", errno.ErrNoDefaultForField)
	tk.MustExec("insert into test_alter_column set a = NULL, b = 'd', c = 'dd'")
	tk.MustQuery("select a from test_alter_column").Check(testkit.Rows("111", "222", "222", "123", "<nil>"))

	// for failing tests
	sql := "alter table db_not_exist.test_alter_column alter column b set default 'c'"
	tk.MustGetErrCode(sql, errno.ErrNoSuchTable)
	sql = "alter table test_not_exist alter column b set default 'c'"
	tk.MustGetErrCode(sql, errno.ErrNoSuchTable)
	sql = "alter table test_alter_column alter column col_not_exist set default 'c'"
	tk.MustGetErrCode(sql, errno.ErrBadField)
	sql = "alter table test_alter_column alter column c set default null"
	tk.MustGetErrCode(sql, errno.ErrInvalidDefault)

	// The followings tests whether adding constraints via change / modify column
	// is forbidden as expected.
	tk.MustExec("drop table if exists mc")
	tk.MustExec("create table mc(a int key nonclustered, b int, c int)")
	err = tk.ExecToErr("alter table mc modify column a int key") // Adds a new primary key
	require.Error(t, err)
	err = tk.ExecToErr("alter table mc modify column c int unique") // Adds a new unique key
	require.Error(t, err)
	result := tk.MustQuery("show create table mc")
	createSQL := result.Rows()[0][1]
	expected := "CREATE TABLE `mc` (\n  `a` int(11) NOT NULL,\n  `b` int(11) DEFAULT NULL,\n  `c` int(11) DEFAULT NULL,\n  PRIMARY KEY (`a`) /*T![clustered_index] NONCLUSTERED */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	require.Equal(t, expected, createSQL)

	// Change / modify column should preserve index options.
	tk.MustExec("drop table if exists mc")
	tk.MustExec("create table mc(a int key nonclustered, b int, c int unique)")
	tk.MustExec("alter table mc modify column a bigint") // NOT NULL & PRIMARY KEY should be preserved
	tk.MustExec("alter table mc modify column b bigint")
	tk.MustExec("alter table mc modify column c bigint") // Unique should be preserved
	result = tk.MustQuery("show create table mc")
	createSQL = result.Rows()[0][1]
	expected = "CREATE TABLE `mc` (\n  `a` bigint(20) NOT NULL,\n  `b` bigint(20) DEFAULT NULL,\n  `c` bigint(20) DEFAULT NULL,\n  PRIMARY KEY (`a`) /*T![clustered_index] NONCLUSTERED */,\n  UNIQUE KEY `c` (`c`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	require.Equal(t, expected, createSQL)

	// Dropping or keeping auto_increment is allowed, however adding is not allowed.
	tk.MustExec("drop table if exists mc")
	tk.MustExec("create table mc(a int key nonclustered auto_increment, b int)")
	tk.MustExec("alter table mc modify column a bigint auto_increment") // Keeps auto_increment
	result = tk.MustQuery("show create table mc")
	createSQL = result.Rows()[0][1]
	expected = "CREATE TABLE `mc` (\n  `a` bigint(20) NOT NULL AUTO_INCREMENT,\n  `b` int(11) DEFAULT NULL,\n  PRIMARY KEY (`a`) /*T![clustered_index] NONCLUSTERED */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	require.Equal(t, expected, createSQL)
	err = tk.ExecToErr("alter table mc modify column a bigint") // Droppping auto_increment is not allow when @@tidb_allow_remove_auto_inc == 'off'
	require.Error(t, err)
	tk.MustExec("set @@tidb_allow_remove_auto_inc = on")
	tk.MustExec("alter table mc modify column a bigint") // Dropping auto_increment is ok when @@tidb_allow_remove_auto_inc == 'on'
	result = tk.MustQuery("show create table mc")
	createSQL = result.Rows()[0][1]
	expected = "CREATE TABLE `mc` (\n  `a` bigint(20) NOT NULL,\n  `b` int(11) DEFAULT NULL,\n  PRIMARY KEY (`a`) /*T![clustered_index] NONCLUSTERED */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	require.Equal(t, expected, createSQL)

	err = tk.ExecToErr("alter table mc modify column a bigint auto_increment") // Adds auto_increment should throw error
	require.Error(t, err)

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t1 (a varchar(10),b varchar(100),c tinyint,d varchar(3071),index(a),index(a,b),index (c,d)) charset = ascii;")
	tk.MustGetErrCode("alter table t1 modify column a varchar(3000);", errno.ErrTooLongKey)
	// check modify column with rename column.
	tk.MustGetErrCode("alter table t1 change column a x varchar(3000);", errno.ErrTooLongKey)
	tk.MustGetErrCode("alter table t1 modify column c bigint;", errno.ErrTooLongKey)

	tk.MustExec("drop table if exists multi_unique")
	tk.MustExec("create table multi_unique (a int unique unique)")
	tk.MustExec("drop table multi_unique")
	tk.MustExec("create table multi_unique (a int key primary key unique unique)")
	tk.MustExec("drop table multi_unique")
	tk.MustExec("create table multi_unique (a int key unique unique key unique)")
	tk.MustExec("drop table multi_unique")
	tk.MustExec("create table multi_unique (a serial serial default value)")
	tk.MustExec("drop table multi_unique")
	tk.MustExec("create table multi_unique (a serial serial default value serial default value)")
	tk.MustExec("drop table multi_unique")

	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1(id int)")
	tk.MustExec("insert into t1(id) values (1);")
	// Keep the fractional precision check independent of wall-clock second boundaries.
	tk.MustExec("set timestamp=12345.123456")
	tk.MustExec("alter table t1 add column update_time3 datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3);")
	tk.MustExec("alter table t1 add column update_time6 datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6);")
	tk.MustExec("set timestamp=default")
	rows := tk.MustQuery("select * from t1").Rows()
	require.Equal(t, "1", rows[0][0])
	updateTime3 := rows[0][1].(string)
	require.Equal(t, "123", updateTime3[len(updateTime3)-3:])
	updateTime6 := rows[0][2].(string)
	require.Equal(t, "123456", updateTime6[len(updateTime6)-6:])

	tk.MustExec("set sql_mode=default")
	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE `t` (`a` int auto_increment, b int, key i(a))")
	tk.MustExec("alter table t alter column a drop default")
	tk.MustGetErrCode("insert into t values ()", errno.ErrNoDefaultForField)
	tk.MustExec("insert into t values (1, a + 1)")

	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE `t` (`a` int)")
	tk.MustExec("alter table t alter column a drop default")
	tk.MustGetErrCode("insert into t values ()", errno.ErrNoDefaultForField)

	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE `t` (`a` enum('a', 'b'))")
	tk.MustExec("alter table t alter column a drop default")
	tk.MustExec("insert into t values ()")
	tk.MustQuery("select * from t").Check(testkit.Rows("<nil>"))

	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE `t` (`a` enum('a', 'b') not null)")
	tk.MustExec("alter table t alter column a drop default")
	tk.MustExec("insert into t values ()")
	tk.MustQuery("select * from t").Check(testkit.Rows("a"))

	tk.MustExec("set sql_mode=''")

	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE `t` (`a` int auto_increment, key i(a))")
	tk.MustExec("alter table t alter column a drop default")
	tk.MustExec("insert into t values ()")
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1364 Field 'a' doesn't have a default value"))
	tk.MustQuery("select * from t").Check(testkit.Rows("1"))

	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE `t` (`a` int)")
	tk.MustExec("alter table t alter column a drop default")
	tk.MustExec("insert into t values ()")
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1364 Field 'a' doesn't have a default value"))
	tk.MustQuery("select * from t").Check(testkit.Rows("<nil>"))

	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE `t` (`a` int not null)")
	tk.MustExec("alter table t alter column a drop default")
	tk.MustExec("insert into t values ()")
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1364 Field 'a' doesn't have a default value"))
	tk.MustQuery("select * from t").Check(testkit.Rows("0"))

	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE `t` (`a` enum('a', 'b'))")
	tk.MustExec("alter table t alter column a drop default")
	tk.MustExec("insert into t values ()")
	tk.MustQuery("select * from t").Check(testkit.Rows("<nil>"))

	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE `t` (`a` enum('a', 'b') not null)")
	tk.MustExec("alter table t alter column a drop default")
	tk.MustExec("insert into t values ()")
	tk.MustQuery("select * from t").Check(testkit.Rows("a"))
}

func assertWarningExec(tk *testkit.TestKit, t *testing.T, sql string, expectedWarn *terror.Error) {
	_, err := tk.Exec(sql)
	require.NoError(t, err)
	st := tk.Session().GetSessionVars().StmtCtx
	require.Equal(t, uint16(1), st.WarningCount())
	require.Truef(t, expectedWarn.Equal(st.GetWarnings()[0].Err), "error:%v", err)
}

func assertAlterWarnExec(tk *testkit.TestKit, t *testing.T, sql string) {
	assertWarningExec(tk, t, sql, dbterror.ErrAlterOperationNotSupported)
}

func TestAlterAlgorithm(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithDDLChecker())
	ddlChecker := dom.DDL().(*schematracker.Checker)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t, t1")
	defer tk.MustExec("drop table if exists t")

	tk.MustExec(`create table t(
	a int,
	b varchar(100),
	c int,
	INDEX idx_c(c)) PARTITION BY RANGE ( a ) (
	PARTITION p0 VALUES LESS THAN (6),
		PARTITION p1 VALUES LESS THAN (11),
		PARTITION p2 VALUES LESS THAN (16),
		PARTITION p3 VALUES LESS THAN (21)
	)`)
	assertAlterWarnExec(tk, t, "alter table t modify column a bigint, ALGORITHM=INPLACE;")
	tk.MustExec("alter table t modify column a bigint, ALGORITHM=INPLACE, ALGORITHM=INSTANT;")
	tk.MustExec("alter table t modify column a bigint, ALGORITHM=DEFAULT;")

	// Test add/drop index
	tk.MustGetErrCode("alter table t add index idx_b(b), ALGORITHM=INSTANT", errno.ErrAlterOperationNotSupportedReason)
	assertAlterWarnExec(tk, t, "alter table t add index idx_b1(b), ALGORITHM=COPY")
	tk.MustExec("alter table t add index idx_b2(b), ALGORITHM=INPLACE")
	tk.MustExec("alter table t add index idx_b3(b), ALGORITHM=DEFAULT")
	assertAlterWarnExec(tk, t, "alter table t drop index idx_b3, ALGORITHM=INPLACE")
	assertAlterWarnExec(tk, t, "alter table t drop index idx_b1, ALGORITHM=COPY")
	tk.MustExec("alter table t drop index idx_b2, ALGORITHM=INSTANT")

	// Test rename
	assertAlterWarnExec(tk, t, "alter table t rename to t1, ALGORITHM=COPY")
	assertAlterWarnExec(tk, t, "alter table t1 rename to t2, ALGORITHM=INPLACE")
	tk.MustExec("alter table t2 rename to t, ALGORITHM=INSTANT")
	tk.MustExec("alter table t rename to t1, ALGORITHM=DEFAULT")
	tk.MustExec("alter table t1 rename to t")

	// Test rename index
	assertAlterWarnExec(tk, t, "alter table t rename index idx_c to idx_c1, ALGORITHM=COPY")
	assertAlterWarnExec(tk, t, "alter table t rename index idx_c1 to idx_c2, ALGORITHM=INPLACE")
	tk.MustExec("alter table t rename index idx_c2 to idx_c, ALGORITHM=INSTANT")
	tk.MustExec("alter table t rename index idx_c to idx_c1, ALGORITHM=DEFAULT")

	// Test corner case for renameIndexes
	tk.MustExec(`create table tscalar(c1 int, col_1_1 int, key col_1(col_1_1))`)
	tk.MustExec("alter table tscalar rename index col_1 to col_2")
	tk.MustExec("admin check table tscalar")
	tk.MustExec("drop table tscalar")

	// Test rename index with scalar function
	ddlChecker.Disable()
	tk.MustExec(`create table tscalar(id int, col_1 json, KEY idx_1 ((cast(col_1 as char(64) array))))`)
	tk.MustExec("alter table tscalar rename index idx_1 to idx_1_1")
	tk.MustExec("admin check table tscalar")
	tk.MustExec("drop table tscalar")
	ddlChecker.Enable()

	// partition.
	assertAlterWarnExec(tk, t, "alter table t ALGORITHM=COPY, truncate partition p1")
	assertAlterWarnExec(tk, t, "alter table t ALGORITHM=INPLACE, truncate partition p2")
	tk.MustExec("alter table t ALGORITHM=INSTANT, truncate partition p3")

	assertAlterWarnExec(tk, t, "alter table t add partition (partition p4 values less than (2002)), ALGORITHM=COPY")
	assertAlterWarnExec(tk, t, "alter table t add partition (partition p5 values less than (3002)), ALGORITHM=INPLACE")
	tk.MustExec("alter table t add partition (partition p6 values less than (4002)), ALGORITHM=INSTANT")

	assertAlterWarnExec(tk, t, "alter table t ALGORITHM=COPY, drop partition p4")
	assertAlterWarnExec(tk, t, "alter table t ALGORITHM=INPLACE, drop partition p5")
	tk.MustExec("alter table t ALGORITHM=INSTANT, drop partition p6")

	// Table options
	assertAlterWarnExec(tk, t, "alter table t comment = 'test', ALGORITHM=COPY")
	assertAlterWarnExec(tk, t, "alter table t comment = 'test', ALGORITHM=INPLACE")
	tk.MustExec("alter table t comment = 'test', ALGORITHM=INSTANT")

	assertAlterWarnExec(tk, t, "alter table t default charset = utf8mb4, ALGORITHM=COPY")
	assertAlterWarnExec(tk, t, "alter table t default charset = utf8mb4, ALGORITHM=INPLACE")
	tk.MustExec("alter table t default charset = utf8mb4, ALGORITHM=INSTANT")
}

func TestTreatOldVersionUTF8AsUTF8MB4(t *testing.T) {
	restoreFunc := config.RestoreFunc()
	defer restoreFunc()
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	defer tk.MustExec("drop table if exists t")

	tk.MustExec("create table t (a varchar(10) character set utf8, b varchar(10) character set ascii) charset=utf8mb4;")
	tk.MustGetErrCode("insert into t set a= x'f09f8c80';", errno.ErrTruncatedWrongValueForField)
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` varchar(10) CHARACTER SET utf8 COLLATE utf8_bin DEFAULT NULL,\n" +
		"  `b` varchar(10) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	// Mock old version table info with column charset is utf8.
	db, ok := domain.GetDomain(tk.Session()).InfoSchema().SchemaByName(ast.NewCIStr("test"))
	tbl := external.GetTableByName(t, tk, "test", "t")
	tblInfo := tbl.Meta().Clone()
	tblInfo.Version = model.TableInfoVersion0
	tblInfo.Columns[0].Version = model.ColumnInfoVersion0
	updateTableInfo := func(tblInfo *model.TableInfo) {
		sctx := testkit.NewSession(t, store)
		err := sessiontxn.NewTxn(context.Background(), sctx)
		require.NoError(t, err)
		txn, err := sctx.Txn(true)
		require.NoError(t, err)
		mt := meta.NewMutator(txn)
		require.True(t, ok)
		err = mt.UpdateTable(db.ID, tblInfo)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
	}
	updateTableInfo(tblInfo)
	tk.MustExec("alter table t add column c varchar(10) character set utf8;") // load latest schema.
	require.True(t, config.GetGlobalConfig().TreatOldVersionUTF8AsUTF8MB4)
	tk.MustExec("insert into t set a= x'f09f8c80'")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` varchar(10) DEFAULT NULL,\n" +
		"  `b` varchar(10) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,\n" +
		"  `c` varchar(10) CHARACTER SET utf8 COLLATE utf8_bin DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TreatOldVersionUTF8AsUTF8MB4 = false
	})
	tk.MustExec("alter table t drop column c;") //  reload schema.
	tk.MustGetErrCode("insert into t set a= x'f09f8c80'", errno.ErrTruncatedWrongValueForField)
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` varchar(10) CHARACTER SET utf8 COLLATE utf8_bin DEFAULT NULL,\n" +
		"  `b` varchar(10) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	// Mock old version table info with table and column charset is utf8.
	tbl = external.GetTableByName(t, tk, "test", "t")
	tblInfo = tbl.Meta().Clone()
	tblInfo.Charset = charset.CharsetUTF8
	tblInfo.Collate = charset.CollationUTF8
	tblInfo.Version = model.TableInfoVersion0
	tblInfo.Columns[0].Version = model.ColumnInfoVersion0
	updateTableInfo(tblInfo)

	config.UpdateGlobal(func(conf *config.Config) {
		conf.TreatOldVersionUTF8AsUTF8MB4 = true
	})
	tk.MustExec("alter table t add column c varchar(10);") //  load latest schema.
	tk.MustExec("insert into t set a= x'f09f8c80'")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` varchar(10) DEFAULT NULL,\n" +
		"  `b` varchar(10) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,\n" +
		"  `c` varchar(10) DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	config.UpdateGlobal(func(conf *config.Config) {
		conf.TreatOldVersionUTF8AsUTF8MB4 = false
	})
	tk.MustExec("alter table t drop column c;") //  reload schema.
	tk.MustGetErrCode("insert into t set a= x'f09f8c80'", errno.ErrTruncatedWrongValueForField)
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` varchar(10) DEFAULT NULL,\n" +
		"  `b` varchar(10) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_bin"))

	// Test modify column charset.
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TreatOldVersionUTF8AsUTF8MB4 = true
	})
	tk.MustExec("alter table t modify column a varchar(10) character set utf8mb4") //  change column charset.
	tbl = external.GetTableByName(t, tk, "test", "t")
	require.Equal(t, charset.CharsetUTF8MB4, tbl.Meta().Columns[0].GetCharset())
	require.Equal(t, charset.CollationUTF8MB4, tbl.Meta().Columns[0].GetCollate())
	require.Equal(t, model.ColumnInfoVersion0, tbl.Meta().Columns[0].Version)
	tk.MustExec("insert into t set a= x'f09f8c80'")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` varchar(10) DEFAULT NULL,\n" +
		"  `b` varchar(10) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	// Test for change column should not modify the column version.
	tk.MustExec("alter table t change column a a varchar(20)") //  change column.
	tbl = external.GetTableByName(t, tk, "test", "t")
	require.Equal(t, charset.CharsetUTF8MB4, tbl.Meta().Columns[0].GetCharset())
	require.Equal(t, charset.CollationUTF8MB4, tbl.Meta().Columns[0].GetCollate())
	require.Equal(t, model.ColumnInfoVersion0, tbl.Meta().Columns[0].Version)

	// Test for v2.1.5 and v2.1.6 that table version is 1 but column version is 0.
	tbl = external.GetTableByName(t, tk, "test", "t")
	tblInfo = tbl.Meta().Clone()
	tblInfo.Charset = charset.CharsetUTF8
	tblInfo.Collate = charset.CollationUTF8
	tblInfo.Version = model.TableInfoVersion1
	tblInfo.Columns[0].Version = model.ColumnInfoVersion0
	tblInfo.Columns[0].SetCharset(charset.CharsetUTF8)
	tblInfo.Columns[0].SetCollate(charset.CollationUTF8)
	updateTableInfo(tblInfo)
	require.True(t, config.GetGlobalConfig().TreatOldVersionUTF8AsUTF8MB4)
	tk.MustExec("alter table t change column b b varchar(20) character set ascii") // reload schema.
	tk.MustExec("insert into t set a= x'f09f8c80'")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` varchar(20) DEFAULT NULL,\n" +
		"  `b` varchar(20) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	config.UpdateGlobal(func(conf *config.Config) {
		conf.TreatOldVersionUTF8AsUTF8MB4 = false
	})
	tk.MustExec("alter table t change column b b varchar(30) character set ascii") // reload schema.
	tk.MustGetErrCode("insert into t set a= x'f09f8c80'", errno.ErrTruncatedWrongValueForField)
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` varchar(20) DEFAULT NULL,\n" +
		"  `b` varchar(30) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_bin"))

	// Test for alter table convert charset
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TreatOldVersionUTF8AsUTF8MB4 = true
	})
	tk.MustExec("alter table t drop column b") // reload schema.
	tk.MustExec("alter table t convert to charset utf8mb4;")

	config.UpdateGlobal(func(conf *config.Config) {
		conf.TreatOldVersionUTF8AsUTF8MB4 = false
	})
	tk.MustExec("alter table t add column b varchar(50);") // reload schema.
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` varchar(20) DEFAULT NULL,\n" +
		"  `b` varchar(50) DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
}

func TestDefaultColumnWithRand(t *testing.T) {
	// Related issue: https://github.com/pingcap/tidb/issues/10377
	store := testkit.CreateMockStoreWithSchemaLease(t, testLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t, t1, t2")

	// create table
	tk.MustExec("create table t (c int(10), c1 int default (rand()))")
	tk.MustExec("create table t1 (c int, c1 double default (rand()))")
	tk.MustExec("create table t2 (c int, c1 double default (rand(1)))")

	// add column with default rand() for table t is forbidden in MySQL 8.0
	tk.MustGetErrCode("alter table t add column c2 double default (rand(2))", errno.ErrBinlogUnsafeSystemFunction)
	tk.MustGetErrCode("alter table t add column c3 int default ((rand()))", errno.ErrBinlogUnsafeSystemFunction)
	tk.MustGetErrCode("alter table t add column c4 int default (((rand(3))))", errno.ErrBinlogUnsafeSystemFunction)

	// insert records
	tk.MustExec("insert into t(c) values (1),(2),(3)")
	tk.MustExec("insert into t1(c) values (1),(2),(3)")
	tk.MustExec("insert into t2(c) values (1),(2),(3)")

	queryStmts := []string{
		"SELECT c1 from t",
		"SELECT c1 from t1",
		"SELECT c1 from t2",
	}
	for _, queryStmt := range queryStmts {
		r := tk.MustQuery(queryStmt).Rows()
		for _, row := range r {
			d, ok := row[0].(float64)
			if ok {
				require.True(t, 0.0 <= d && d < 1.0, "rand() return a random floating-point value in the range 0 <= v < 1.0.")
			}
		}
	}

	tk.MustQuery("show create table t").Check(testkit.Rows(
		"t CREATE TABLE `t` (\n" +
			"  `c` int(10) DEFAULT NULL,\n" +
			"  `c1` int(11) DEFAULT (rand())\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustQuery("show create table t1").Check(testkit.Rows(
		"t1 CREATE TABLE `t1` (\n" +
			"  `c` int(11) DEFAULT NULL,\n" +
			"  `c1` double DEFAULT (rand())\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustQuery("show create table t2").Check(testkit.Rows(
		"t2 CREATE TABLE `t2` (\n" +
			"  `c` int(11) DEFAULT NULL,\n" +
			"  `c1` double DEFAULT (rand(1))\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	// use a non-existent function name
	tk.MustGetErrCode("CREATE TABLE t3 (c int, c1 int default a_function_not_supported_yet());", errno.ErrDefValGeneratedNamedFunctionIsNotAllowed)
}

// TestDefaultValueAsExpressions is used for tests that are inconvenient to place in the pkg/tests directory.
func TestDefaultValueAsExpressions(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, testLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	t.Run("binary expression defaults", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table binary_defaults (id int primary key, u binary(50) default (uuid()), b binary(50) default (uuid_to_bin(uuid())), v varbinary(50) default (uuid()), literal binary(4) default 'a', nullable binary(4) default null)")
		defer tk.MustExec("drop table binary_defaults")
		tk.MustExec("insert into binary_defaults(id) values (1), (2)")
		tk.MustQuery("select length(u), length(b), length(v), hex(literal), nullable is null, hex(substr(u,37)) = repeat('00',14), hex(substr(b,17)) = repeat('00',34) from binary_defaults order by id").Check(testkit.Rows("50 50 36 61000000 1 1 1", "50 50 36 61000000 1 1 1"))
		tk.MustQuery("select count(distinct u), count(distinct b) from binary_defaults").Check(testkit.Rows("2 2"))
		tk.MustExec("alter table binary_defaults alter column u set default (uuid())")
		tk.MustExec("insert into binary_defaults(id) values (3)")
		tk.MustQuery("select length(u), hex(substr(u,37)) = repeat('00',14) from binary_defaults where id = 3").Check(testkit.Rows("50 1"))
		tk.MustExec("alter table binary_defaults modify column u binary(60) default (uuid())")
		tk.MustExec("insert into binary_defaults(id) values (4)")
		tk.MustQuery("select length(u), hex(substr(u,37)) = repeat('00',24) from binary_defaults where id = 4").Check(testkit.Rows("60 1"))
	})
	tk.MustExec("drop table if exists t, t1, t2")

	// date_format
	tk.MustExec("create table t6 (c int(10), c1 int default (date_format(now(),'%Y-%m-%d %H:%i:%s')))")
	tk.MustExec("create table t7 (c int(10), c1 date default (date_format(now(),'%Y-%m')))")
	// Error message like: Error 1292 (22007): Truncated incorrect DOUBLE value: '2024-03-05 16:37:25'.
	tk.MustGetErrCode("insert into t6(c) values (1)", errno.ErrTruncatedWrongValue)
	tk.MustGetErrCode("insert into t7(c) values (1)", errno.ErrTruncatedWrongValue)

	// user
	tk.MustExec("create table t (c int(10), c1 varchar(256) default (upper(substring_index(user(),'@',1))));")
	tk.Session().GetSessionVars().User = &auth.UserIdentity{Username: "root", Hostname: "localhost"}
	tk.MustExec("insert into t(c) values (1),(2),(3)")
	tk.Session().GetSessionVars().User = &auth.UserIdentity{Username: "xyz", Hostname: "localhost"}
	tk.MustExec("insert into t(c) values (4),(5),(6)")
	tk.MustExec("insert into t values (7, default)")
	rows := tk.MustQuery("SELECT c1 from t order by c").Rows()
	for i, row := range rows {
		d, ok := row[0].(string)
		require.True(t, ok)
		if i < 3 {
			require.Equal(t, "ROOT", d)
		} else {
			require.Equal(t, "XYZ", d)
		}
	}

	// replace
	tk.MustExec("create table t1 (c int(10), c1 int default (REPLACE(UPPER(UUID()), '-', '')))")
	// Different UUID values will result in different error code.
	_, err := tk.Exec("insert into t1(c) values (1)")
	originErr := errors.Cause(err)
	tErr, ok := originErr.(*terror.Error)
	require.Truef(t, ok, "expect type 'terror.Error', but obtain '%T': %v", originErr, originErr)
	sqlErr := terror.ToSQLError(tErr)
	if int(sqlErr.Code) != errno.ErrTruncatedWrongValue {
		require.Equal(t, errno.ErrDataOutOfRange, int(sqlErr.Code))
	}
	// test modify column
	// The error message has UUID, so put this test here.
	tk.MustExec("create table t2(c int(10), c1 varchar(256) default (REPLACE(UPPER(UUID()), '-', '')), index idx(c1));")
	tk.MustExec("insert into t2(c) values (1),(2),(3);")
	tk.MustGetErrCode("alter table t2 modify column c1 varchar(30) default 'xx';", errno.WarnDataTruncated)
	// test add column for enum
	nowStr := time.Now().Format("2006-01")
	sql := fmt.Sprintf("alter table t2 add column c3 enum('%v','n')", nowStr) + " default (date_format(now(),'%Y-%m'))"
	tk.MustExec(sql)
	tk.MustExec("insert into t2(c) values (4);")
	tk.MustQuery("select c3 from t2").Check(testkit.Rows(nowStr, nowStr, nowStr, nowStr))
}

func TestChangingDBCharset(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("DROP DATABASE IF EXISTS alterdb1")
	tk.MustExec("CREATE DATABASE alterdb1 CHARSET=utf8 COLLATE=utf8_unicode_ci")

	// No default DB errors.
	noDBFailedCases := []struct {
		stmt   string
		errMsg string
	}{
		{
			"ALTER DATABASE CHARACTER SET = 'utf8'",
			"[planner:1046]No database selected",
		},
		{
			"ALTER SCHEMA `` CHARACTER SET = 'utf8'",
			"[ddl:1102]Incorrect database name ''",
		},
	}
	for _, fc := range noDBFailedCases {
		require.EqualError(t, tk.ExecToErr(fc.stmt), fc.errMsg)
	}

	verifyDBCharsetAndCollate := func(dbName, chs string, coll string) {
		// check `SHOW CREATE SCHEMA`.
		r := tk.MustQuery("SHOW CREATE SCHEMA " + dbName).Rows()[0][1].(string)
		require.True(t, strings.Contains(r, "CHARACTER SET "+chs))

		template := `SELECT
					DEFAULT_CHARACTER_SET_NAME,
					DEFAULT_COLLATION_NAME
				FROM INFORMATION_SCHEMA.SCHEMATA
				WHERE SCHEMA_NAME = '%s'`
		sql := fmt.Sprintf(template, dbName)
		tk.MustQuery(sql).Check(testkit.Rows(fmt.Sprintf("%s %s", chs, coll)))

		dom := domain.GetDomain(tk.Session())
		// Make sure the table schema is the new schema.
		err := dom.Reload()
		require.NoError(t, err)
		dbInfo, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr(dbName))
		require.Equal(t, true, ok)
		require.Equal(t, chs, dbInfo.Charset)
		require.Equal(t, coll, dbInfo.Collate)
	}

	tk.MustExec("ALTER SCHEMA alterdb1 COLLATE = utf8mb4_general_ci")
	verifyDBCharsetAndCollate("alterdb1", "utf8mb4", "utf8mb4_general_ci")

	tk.MustExec("DROP DATABASE IF EXISTS alterdb2")
	tk.MustExec("CREATE DATABASE alterdb2 CHARSET=utf8 COLLATE=utf8_unicode_ci")
	tk.MustExec("USE alterdb2")

	failedCases := []struct {
		stmt   string
		errMsg string
	}{
		{
			"ALTER SCHEMA `` CHARACTER SET = 'utf8'",
			"[ddl:1102]Incorrect database name ''",
		},
		{
			"ALTER DATABASE CHARACTER SET = ''",
			"[parser:1115]Unknown character set: ''",
		},
		{
			"ALTER DATABASE CHARACTER SET = 'INVALID_CHARSET'",
			"[parser:1115]Unknown character set: 'INVALID_CHARSET'",
		},
		{
			"ALTER SCHEMA COLLATE = ''",
			"[ddl:1273]Unknown collation: ''",
		},
		{
			"ALTER DATABASE COLLATE = 'INVALID_COLLATION'",
			"[ddl:1273]Unknown collation: 'INVALID_COLLATION'",
		},
		{
			"ALTER DATABASE CHARACTER SET = 'utf8' DEFAULT CHARSET = 'utf8mb4'",
			"[ddl:1302]Conflicting declarations: 'CHARACTER SET utf8' and 'CHARACTER SET utf8mb4'",
		},
		{
			"ALTER SCHEMA CHARACTER SET = 'utf8' COLLATE = 'utf8mb4_bin'",
			"[ddl:1302]Conflicting declarations: 'CHARACTER SET utf8' and 'CHARACTER SET utf8mb4'",
		},
		{
			"ALTER DATABASE COLLATE = 'utf8mb4_bin' COLLATE = 'utf8_bin'",
			"[ddl:1302]Conflicting declarations: 'CHARACTER SET utf8mb4' and 'CHARACTER SET utf8'",
		},
	}

	for _, fc := range failedCases {
		require.EqualError(t, tk.ExecToErr(fc.stmt), fc.errMsg)
	}
	tk.MustExec("ALTER SCHEMA CHARACTER SET = 'utf8' COLLATE = 'utf8_unicode_ci'")
	verifyDBCharsetAndCollate("alterdb2", "utf8", "utf8_unicode_ci")

	tk.MustExec("ALTER SCHEMA CHARACTER SET = 'utf8mb4'")
	verifyDBCharsetAndCollate("alterdb2", "utf8mb4", "utf8mb4_bin")

	tk.MustExec("ALTER SCHEMA CHARACTER SET = 'utf8mb4' COLLATE = 'utf8mb4_general_ci'")
	verifyDBCharsetAndCollate("alterdb2", "utf8mb4", "utf8mb4_general_ci")

	// Test changing charset of schema with uppercase name. See https://github.com/pingcap/tidb/issues/19273.
	tk.MustExec("drop database if exists TEST_UPPERCASE_DB_CHARSET;")
	tk.MustExec("create database TEST_UPPERCASE_DB_CHARSET;")
	tk.MustExec("use TEST_UPPERCASE_DB_CHARSET;")
	tk.MustExec("alter database TEST_UPPERCASE_DB_CHARSET default character set utf8;")
	tk.MustExec("alter database TEST_UPPERCASE_DB_CHARSET default character set utf8mb4;")
}

func TestSqlFunctionsInGeneratedColumns(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test")
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t, t1")

	// In generated columns expression, these items are not allowed:
	// 1. Blocked function (for full function list, please visit https://github.com/mysql/mysql-server/blob/5.7/errno-test/suite/gcol/inc/gcol_blocked_sql_funcs_main.inc)
	// Note: This list is not complete, if you need a complete list, please refer to MySQL 5.7 source code.
	tk.MustGetErrCode("create table t (a int, b int as (sysdate()))", errno.ErrGeneratedColumnFunctionIsNotAllowed)
	// 2. Non-builtin function
	tk.MustGetErrCode("create table t (a int, b int as (non_exist_funcA()))", errno.ErrGeneratedColumnFunctionIsNotAllowed)
	// 3. values(x) function
	tk.MustGetErrCode("create table t (a int, b int as (values(a)))", errno.ErrGeneratedColumnFunctionIsNotAllowed)
	// 4. Subquery
	tk.MustGetErrCode("create table t (a int, b int as ((SELECT 1 FROM t1 UNION SELECT 1 FROM t1)))", errno.ErrGeneratedColumnFunctionIsNotAllowed)
	// 5. Variable & functions related to variable
	tk.MustExec("set @x = 1")
	tk.MustGetErrCode("create table t (a int, b int as (@x))", errno.ErrGeneratedColumnFunctionIsNotAllowed)
	tk.MustGetErrCode("create table t (a int, b int as (@@max_connections))", errno.ErrGeneratedColumnFunctionIsNotAllowed)
	tk.MustGetErrCode("create table t (a int, b int as (@y:=1))", errno.ErrGeneratedColumnFunctionIsNotAllowed)
	tk.MustGetErrCode(`create table t (a int, b int as (getvalue("x")))`, errno.ErrGeneratedColumnFunctionIsNotAllowed)
	tk.MustGetErrCode(`create table t (a int, b int as (setvalue("y", 1)))`, errno.ErrGeneratedColumnFunctionIsNotAllowed)
	// 6. Aggregate function
	tk.MustGetErrCode("create table t1 (a int, b int as (avg(a)));", errno.ErrInvalidGroupFuncUse)

	// Determinate functions are allowed:
	tk.MustExec("create table t1 (a int, b int generated always as (abs(a)) virtual)")
	tk.MustExec("insert into t1 values (-1, default)")
	tk.MustQuery("select * from t1").Check(testkit.Rows("-1 1"))

	// Functions added in MySQL 8.0, but now not supported in TiDB
	// They will be deal with non-exists function, and throw error.git
	tk.MustGetErrCode("create table t (a int, b int as (updatexml(1, 1, 1)))", errno.ErrGeneratedColumnFunctionIsNotAllowed)
	tk.MustGetErrCode("create table t (a int, b int as (statement_digest(1)))", errno.ErrGeneratedColumnFunctionIsNotAllowed)
	tk.MustGetErrCode("create table t (a int, b int as (statement_digest_text(1)))", errno.ErrGeneratedColumnFunctionIsNotAllowed)

	// NOTE (#18150): In creating generated column, row value is not allowed.
	tk.MustGetErrCode("create table t (a int, b int as ((a, a)))", errno.ErrGeneratedColumnRowValueIsNotAllowed)
	tk.MustExec("create table t (a int, b int as ((a)))")

	t.Run("validation does not expose zero-date warnings", func(t *testing.T) {
		for _, ddl := range []struct {
			name  string
			setup string
			stmt  string
		}{
			{"create", "", "create table zero_date (a int, b int as (year('0000-00-00 00:00:00')) virtual)"},
			{"add", "create table zero_date (a int)", "alter table zero_date add column b int as (year('0000-00-00 00:00:00')) virtual"},
			{"modify", "create table zero_date (a int, b int as (a + 1) virtual)", "alter table zero_date modify column b int as (year('0000-00-00 00:00:00')) virtual"},
		} {
			t.Run(ddl.name, func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("set sql_mode = 'NO_ZERO_DATE'")
				t.Cleanup(func() { tk.MustExec("drop table if exists zero_date") })
				if ddl.setup != "" {
					tk.MustExec(ddl.setup)
				}
				tk.MustExec(ddl.stmt)
				tk.MustQuery("show warnings").Check(testkit.Rows())
				tk.MustExec("insert into zero_date (a) values (1)")
				tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1292 Incorrect datetime value: '0000-00-00 00:00:00.000000'"))
			})
		}
	})

	t.Run("reject MATCH before persisting generated columns", func(t *testing.T) {
		for _, expr := range []string{
			"match(a) against ('b')",
			"match(a) against ('b' in boolean mode)",
			"abs(match(a) against ('b' in natural language mode))",
		} {
			for _, ddl := range []struct {
				name    string
				setup   string
				stmt    string
				columns []string
			}{
				{"create", "", "create table match_generated (a varchar(20), r int as (%s) virtual)", nil},
				{"add", "create table match_generated (a varchar(20))", "alter table match_generated add column r int as (%s) virtual", []string{"a"}},
				{"modify", "create table match_generated (a varchar(20), r int as (length(a)) virtual)", "alter table match_generated modify column r int as (%s) virtual", []string{"a", "r"}},
				{"partitioned add", "create table match_generated (id int, a varchar(20)) partition by range (id) (partition p values less than (10))", "alter table match_generated add column r int as (%s) virtual", []string{"id", "a"}},
			} {
				t.Run(ddl.name+"/"+expr, func(t *testing.T) {
					tk := testkit.NewTestKit(t, store)
					tk.MustExec("use test")
					t.Cleanup(func() { tk.MustExec("drop table if exists match_generated") })
					if ddl.setup != "" {
						tk.MustExec(ddl.setup)
					}
					err := tk.ExecToErr(fmt.Sprintf(ddl.stmt, expr))
					require.EqualError(t, err, "[ddl:3763]Expression of generated column 'r' contains a disallowed function: match.")
					sqlErr := terror.ToSQLError(errors.Cause(err).(*terror.Error))
					require.Equal(t, uint16(3763), sqlErr.Code)
					require.Equal(t, "HY000", sqlErr.State)
					require.NoError(t, domain.GetDomain(tk.Session()).Reload())
					tk.MustQuery("select column_name from information_schema.columns where table_schema = 'test' and table_name = 'match_generated' order by ordinal_position").Check(testkit.Rows(ddl.columns...))
					if ddl.name == "modify" {
						tk.MustExec("insert into match_generated (a) values ('abc')")
						tk.MustQuery("select r from match_generated").Check(testkit.Rows("3"))
					}
				})
			}
		}
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustGetErrCode("create table match_index (a varchar(20), key idx ((match(a) against ('b'))))", errno.ErrFunctionalIndexFunctionIsNotAllowed)
	})

	t.Run("reject invalid JSON argument types in CREATE TABLE", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustGetErrCode("create table invalid_json_create (c0 int, c1 int as (json_contains(c0, '1')) virtual)", errno.ErrInvalidTypeForJSON)
		tk.MustGetErrCode("create table invalid_json_stored (c0 int, c1 int as (json_extract(c0, '$.number')) stored)", errno.ErrInvalidTypeForJSON)
		tk.MustExec("create table valid_json_generated (c0 json, c1 int as (json_contains(c0, '1')) virtual)")
		tk.MustExec("insert into valid_json_generated (c0) values ('[1]')")
		tk.MustQuery("select c1 from valid_json_generated").Check(testkit.Rows("1"))
	})

	t.Run("reject invalid JSON argument types in ADD COLUMN", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table invalid_json_alter (c0 int)")
		tk.MustGetErrCode("alter table invalid_json_alter add column c1 int as (json_extract(c0, '$.number')) virtual", errno.ErrInvalidTypeForJSON)
		tk.MustQuery("select column_name from information_schema.columns where table_schema = 'test' and table_name = 'invalid_json_alter'").Check(testkit.Rows("c0"))
		tk.MustExec("create table after_invalid_json_generated (id int)")
		require.NoError(t, domain.GetDomain(tk.Session()).Reload())
	})

	t.Run("reject invalid JSON argument types in partitioned ADD COLUMN", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table invalid_json_partitioned (c0 int) partition by range (c0) (partition p values less than (10))")
		tk.MustGetErrCode("alter table invalid_json_partitioned add column c1 int as (json_contains(c0, '1')) virtual", errno.ErrInvalidTypeForJSON)
		tk.MustQuery("select column_name from information_schema.columns where table_schema = 'test' and table_name = 'invalid_json_partitioned'").Check(testkit.Rows("c0"))
		tk.MustExec("alter table invalid_json_partitioned add column c2 int")
		tk.MustExec("insert into invalid_json_partitioned (c0) values (1)")
		tk.MustQuery("select c0 from invalid_json_partitioned").Check(testkit.Rows("1"))
		tk.MustExec("create table after_invalid_json_partitioned (id int)")
		require.NoError(t, domain.GetDomain(tk.Session()).Reload())
	})

	t.Run("reject invalid JSON argument types in MODIFY COLUMN", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table invalid_json_modify (c0 int, c1 int as (c0 + 1) virtual)")
		tk.MustGetErrCode("alter table invalid_json_modify modify column c1 int as (json_contains(c0, '1')) virtual", errno.ErrInvalidTypeForJSON)
		tk.MustExec("insert into invalid_json_modify (c0) values (1)")
		tk.MustQuery("select c1 from invalid_json_modify").Check(testkit.Rows("2"))
	})
}

func TestGeneratedColumnWeekMode(t *testing.T) {
	store := testkit.CreateMockStore(t)
	for _, mode := range []int{0, 3} {
		t.Run(fmt.Sprintf("Mode%d", mode), func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			other := testkit.NewTestKit(t, store)
			for _, session := range []*testkit.TestKit{tk, other} {
				session.MustExec("use test")
			}
			tk.MustExec(fmt.Sprintf("set default_week_format=%d", mode))
			other.MustExec(fmt.Sprintf("set default_week_format=%d", 3-mode))
			week := "1"
			uniqueWeek := "0"
			if mode == 3 {
				week, uniqueWeek = "52", "53"
			}

			t.Run("UniqueCrossSession", func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				other := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				other.MustExec("use test")
				tk.MustExec(fmt.Sprintf("set default_week_format=%d", mode))
				other.MustExec(fmt.Sprintf("set default_week_format=%d", 3-mode))
				tk.MustExec("drop table if exists t_unique")
				tk.MustExec("create table t_unique(id int primary key, d date, w int as (week(d)) virtual, unique key uk_w(w))")
				tk.MustExec("insert into t_unique(id,d) values (1,'2021-01-01')")
				// Distinct primary keys ensure this checks the generated column's unique index.
				other.MustGetErrCode("insert into t_unique(id,d) values (2,'2021-01-01')", errno.ErrDupEntry)
				for _, session := range []*testkit.TestKit{tk, other} {
					session.MustQuery("select count(*) from t_unique").Check(testkit.Rows("1"))
					session.MustQuery("select * from t_unique where id=2").Check(testkit.Rows())
					for _, hint := range []string{"ignore index(uk_w)", "force index(uk_w)"} {
						session.MustQuery("select id,d,w from t_unique " + hint).Check(testkit.Rows("1 2021-01-01 " + uniqueWeek))
					}
					session.MustExec("admin check table t_unique")
				}
			})

			tk.MustExec("drop table if exists t_week")
			tk.MustExec("create table t_week(id int primary key, d date, w int as (week(d)), key idx_w(w))")
			tk.MustExec("insert into t_week(id,d) values (1,'2023-01-01')")
			for _, session := range []*testkit.TestKit{tk, other} {
				for _, hint := range []string{"ignore index(idx_w)", "force index(idx_w)"} {
					session.MustQuery("select id,d,w from t_week " + hint).Check(testkit.Rows("1 2023-01-01 " + week))
				}
				session.MustExec("admin check table t_week")
			}
			tbl := external.GetTableByName(t, tk, "test", "t_week")
			require.Equal(t, fmt.Sprintf("week(`d`, %d)", mode), tbl.Meta().Columns[2].GeneratedExprString)
			require.Contains(t, tk.MustQuery("show create table t_week").Rows()[0][1], fmt.Sprintf("week(`d`, %d)", mode))
			other.MustExec("update t_week set d='2023-01-08' where id=1")
			updatedWeek := "2"
			if mode == 3 {
				updatedWeek = "1"
			}
			for _, session := range []*testkit.TestKit{tk, other} {
				session.MustQuery("select w from t_week ignore index(idx_w)").Check(testkit.Rows(updatedWeek))
				session.MustQuery("select w from t_week force index(idx_w)").Check(testkit.Rows(updatedWeek))
				session.MustExec("admin check table t_week")
			}
			other.MustExec("delete from t_week where id=1")
			for _, session := range []*testkit.TestKit{tk, other} {
				session.MustQuery("select * from t_week").Check(testkit.Rows())
				session.MustExec("admin check table t_week")
			}
			// Ordinary WEEK calls retain their session-dependent behavior.
			tk.MustQuery("select week('2023-01-01')").Check(testkit.Rows(week))
		})
	}
	t.Run("DefinitionPaths", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		for _, definition := range []string{
			"create table t_paths(d date, w int as (week(d)))",
			"alter table t_paths add column w int as (week(d))",
			"alter table t_paths modify column w int as (week(d))",
			"alter table t_paths change column w w int as (week(d))",
		} {
			tk.MustExec("drop table if exists t_paths")
			tk.MustExec("set default_week_format=0")
			if strings.Contains(definition, "add column") {
				tk.MustExec("create table t_paths(d date)")
			} else if strings.HasPrefix(definition, "alter") {
				tk.MustExec("create table t_paths(d date, w int as (week(d)))")
			}
			tk.MustExec("set default_week_format=3")
			tk.MustExec(definition)
			tk.MustExec("insert into t_paths(d) values ('2023-01-01')")
			tk.MustExec("set default_week_format=0")
			tk.MustExec("alter table t_paths add index idx_w(w)")
			tbl := external.GetTableByName(t, tk, "test", "t_paths")
			require.Equal(t, "week(`d`, 3)", tbl.Meta().Columns[1].GeneratedExprString)
			tk.MustQuery("select w from t_paths ignore index(idx_w)").Check(testkit.Rows("52"))
			tk.MustQuery("select w from t_paths force index(idx_w)").Check(testkit.Rows("52"))
			tk.MustExec("admin check table t_paths")
		}
	})

	t.Run("LegacyUnchangedDefinitions", func(t *testing.T) {
		for _, columnKind := range []string{"stored", "virtual, key idx_w(w)"} {
			t.Run(columnKind, func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("set default_week_format=0")
				tk.MustExec("drop table if exists t_legacy")
				tk.MustExec("create table t_legacy(d date, w int as (week(d)) " + columnKind + ")")

				// Simulate metadata written before omitted WEEK modes were persisted.
				db, ok := domain.GetDomain(tk.Session()).InfoSchema().SchemaByName(ast.NewCIStr("test"))
				require.True(t, ok)
				info := external.GetTableByName(t, tk, "test", "t_legacy").Meta().Clone()
				info.Columns[1].GeneratedExprString = "week(`d`)"
				require.NoError(t, kv.RunInNewTxn(context.Background(), store, true, func(_ context.Context, txn kv.Transaction) error {
					return meta.NewMutator(txn).UpdateTable(db.ID, info)
				}))
				tk.MustExec("alter table t_legacy add column extra int") // Load the legacy metadata.
				require.Equal(t, "week(`d`)", external.GetTableByName(t, tk, "test", "t_legacy").Meta().Columns[1].GeneratedExprString)
				tk.MustExec("insert into t_legacy(d) values ('2023-01-01')")

				storage := "virtual"
				if columnKind == "stored" {
					storage = "stored"
				}
				for _, change := range []struct{ definition, name string }{
					{"modify column w", "w"},
					{"change column w renamed", "renamed"},
				} {
					// An unchanged definition must not capture a new session's week mode.
					tk.MustExec("set default_week_format=3")
					tk.MustExec("alter table t_legacy " + change.definition + " int as (week(d)) " + storage + " comment 'preserved'")
					require.NotContains(t, lastDDLJobQuery(tk), ", 3")
					col := external.GetTableByName(t, tk, "test", "t_legacy").Meta().Columns[1]
					require.Equal(t, "week(`d`)", col.GeneratedExprString)
					require.Equal(t, "preserved", col.Comment)
					tk.MustGetErrCode("alter table t_legacy modify column "+change.name+" int as (week(d,3)) "+storage, errno.ErrUnsupportedOnGeneratedColumn)
					tk.MustGetErrCode("alter table t_legacy modify column "+change.name+" int as (week(d) + 1) "+storage, errno.ErrUnsupportedOnGeneratedColumn)

					tk.MustExec("set default_week_format=0")
					tk.MustQuery("select " + change.name + " from t_legacy").Check(testkit.Rows("1"))
					if storage == "virtual" {
						tk.MustQuery("select " + change.name + " from t_legacy ignore index(idx_w)").Check(testkit.Rows("1"))
						tk.MustQuery("select " + change.name + " from t_legacy force index(idx_w)").Check(testkit.Rows("1"))
					}
					tk.MustExec("admin check table t_legacy")
				}
			})
		}
	})

	t.Run("StoredNestedAndExplicitModes", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set default_week_format=3")
		tk.MustExec("drop table if exists t_modes")
		tk.MustExec("create table t_modes(d date, m int, s int as (week(d)) stored, n int as (abs(week(d)) + week(d)), w0 int as (week(d,0)), w3 int as (week(d,3)), wn int as (week(d,null)), wm int as (week(d,m)), we int as (week(d,abs(m))))")
		tbl := external.GetTableByName(t, tk, "test", "t_modes")
		for i, expr := range []string{"week(`d`, 3)", "abs(week(`d`, 3)) + week(`d`, 3)", "week(`d`, 0)", "week(`d`, 3)", "week(`d`, null)", "week(`d`, `m`)", "week(`d`, abs(`m`))"} {
			require.Equal(t, expr, tbl.Meta().Columns[i+2].GeneratedExprString)
		}
		for _, mode := range []int{0, 3} {
			tk.MustExec(fmt.Sprintf("set default_week_format=%d", mode))
			tk.MustExec("insert into t_modes(d,m) values ('2023-01-01',3)")
			tk.MustQuery("select distinct s,n,w0,w3,wn,wm,we from t_modes").Check(testkit.Rows("52 104 1 52 1 52 52"))
		}
	})
}

func TestGeneratedColumnWeekModeSessionVars(t *testing.T) {
	original := config.GetGlobalConfig().Experimental.AllowsExpressionIndex
	t.Cleanup(func() {
		config.UpdateGlobal(func(conf *config.Config) { conf.Experimental.AllowsExpressionIndex = original })
	})
	config.UpdateGlobal(func(conf *config.Config) { conf.Experimental.AllowsExpressionIndex = true })
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	checkJob := func(t *testing.T, query, mode string) {
		t.Helper()
		rows := tk.MustQuery("admin show ddl job queries limit 1").Rows()
		jobID, err := strconv.ParseInt(rows[0][0].(string), 10, 64)
		require.NoError(t, err)
		var job *model.Job
		require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
			job, err = meta.NewMutator(txn).GetHistoryDDLJob(jobID)
			return err
		}))
		require.NotNil(t, job)
		require.Equal(t, query, job.Query)
		require.Equal(t, mode, job.SessionVars[vardef.DefaultWeekFormat])
		if job.Type == model.ActionCreateTable {
			require.Contains(t, job.SessionVars, vardef.TiDBScatterRegion)
		}
	}
	t.Run("prepared statement reuse", func(t *testing.T) {
		const query = "create table t(d date, w int as (week(d)))"
		tk.MustExec("set default_week_format=0")
		tk.MustExec("prepare week_ddl from '" + query + "'")
		for _, mode := range []string{"3", "0"} {
			tk.MustExec("drop table if exists t")
			tk.MustExec("set default_week_format=" + mode)
			tk.MustExec("execute week_ddl")
			checkJob(t, query, mode)
			col := external.GetTableByName(t, tk, "test", "t").Meta().Columns[1]
			require.Equal(t, "week(`d`, "+mode+")", col.GeneratedExprString)
		}
		tk.MustExec("deallocate prepare week_ddl")
	})
	for _, tc := range []struct {
		name, setup, ddl string
	}{
		{"create virtual", "", "create table t(d date, w int as (week(d)), key idx(w))"},
		{"create stored", "", "create table t(d date, w int as (week(d)) stored)"},
		{"add", "create table t(d date)", "alter table t add column w int as (week(d))"},
		{"modify", "create table t(d date, w int as (dayofmonth(d)))", "alter table t modify column w int as (week(d))"},
		{"change", "create table t(d date, old_w int as (dayofmonth(d)))", "alter table t change column old_w w int as (week(d))"},
		{"create expression index", "", "create table t(d date, key idx((week(d))))"},
		{"add expression index", "create table t(d date)", "alter table t add index idx((week(d)))"},
		{"standalone expression index", "create table t(d date)", "create index idx on t((week(d)))"},
		{"multi schema", "create table t(d date)", "alter table t add column w int as (week(d)), add column explicit_w int as (week(d,0)), add index idx((week(d)))"},
		{"comments", "", "CREATE TABLE t(d date, w int AS (WEEK(d /* ) */)), tag varchar(20) DEFAULT 'week(d)')"},
	} {
		for _, mode := range []string{"0", "3"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				tk.MustExec("drop table if exists t")
				tk.MustExec("set default_week_format=" + mode)
				if tc.setup != "" {
					tk.MustExec(tc.setup)
				}
				tk.MustExec(tc.ddl)
				checkJob(t, tc.ddl, mode)
				for _, col := range external.GetTableByName(t, tk, "test", "t").Meta().Columns {
					if !col.IsGenerated() {
						continue
					}
					expectedMode := mode
					if col.Name.L == "explicit_w" {
						expectedMode = "0"
					}
					require.Equal(t, "week(`d`, "+expectedMode+")", col.GeneratedExprString)
				}
			})
		}
	}
}

func TestExpressionIndexWeekMode(t *testing.T) {
	original := config.GetGlobalConfig().Experimental.AllowsExpressionIndex
	t.Cleanup(func() {
		config.UpdateGlobal(func(conf *config.Config) { conf.Experimental.AllowsExpressionIndex = original })
	})
	config.UpdateGlobal(func(conf *config.Config) { conf.Experimental.AllowsExpressionIndex = false })
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	other := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	other.MustExec("use test")
	tk.MustExec("drop table if exists t_expr, t_date_sub")
	tk.MustGetErrCode("create table t_expr(d date, key idx_w((week(d))))", errno.ErrUnsupportedDDLOperation)
	tk.MustExec("create table t_expr(d date)")
	tk.MustGetErrCode("create index idx_w on t_expr((week(d)))", errno.ErrUnsupportedDDLOperation)
	// The experimental gate applies to direct expression indexes, not generated-column indexes.
	tk.MustExec("create table t_date_sub(d date, prev date as (date_sub(d, interval 1 day)), key idx_prev(prev))")
	tk.MustExec("insert into t_date_sub(d) values ('2023-01-01')")
	tk.MustQuery("select prev from t_date_sub force index(idx_prev)").Check(testkit.Rows("2022-12-31"))
	tk.MustExec("admin check table t_date_sub")
	config.UpdateGlobal(func(conf *config.Config) { conf.Experimental.AllowsExpressionIndex = true })
	checkWeekIndexRange := func(session *testkit.TestKit, query string) {
		plan := session.MustQuery("explain format='brief' " + query).Rows()
		for _, row := range plan {
			if strings.Contains(row[0].(string), "IndexRangeScan") &&
				strings.Contains(row[3].(string), "index:idx_w(") &&
				strings.Contains(row[4].(string), "range:[52,52]") {
				return
			}
		}
		require.Failf(t, "expected an equality range on idx_w", "query: %s, plan: %v", query, plan)
	}

	for _, definition := range []string{
		"create table t_expr(id int primary key, d date, key idx_w((week(d))))",
		"create index idx_w on t_expr((week(d)))",
		"alter table t_expr add index idx_w((week(d)))",
	} {
		tk.MustExec("drop table t_expr")
		tk.MustExec("set default_week_format=3")
		if !strings.HasPrefix(definition, "create table") {
			tk.MustExec("create table t_expr(id int primary key, d date)")
			tk.MustExec("insert into t_expr values (1,'2023-01-01')")
		}
		tk.MustExec(definition)
		if strings.HasPrefix(definition, "create table") {
			tk.MustExec("insert into t_expr values (1,'2023-01-01')")
		}
		tbl := external.GetTableByName(t, tk, "test", "t_expr")
		require.Len(t, tbl.Meta().Columns, 3)
		require.True(t, tbl.Meta().Columns[2].Hidden)
		require.Equal(t, "week(`d`, 3)", tbl.Meta().Columns[2].GeneratedExprString)
		other.MustExec("set default_week_format=0")
		other.MustExec("insert into t_expr values (2,'2023-01-01')")
		for _, session := range []*testkit.TestKit{tk, other} {
			checkWeekIndexRange(session, "select id from t_expr force index(idx_w) where week(d,3)=52 order by id")
			session.MustQuery("select id from t_expr force index(idx_w) where week(d,3)=52 order by id").Check(testkit.Rows("1", "2"))
			session.MustExec("admin check table t_expr")
		}
		other.MustExec("update t_expr set d='2023-01-08' where id=2")
		for _, session := range []*testkit.TestKit{tk, other} {
			checkWeekIndexRange(session, "select id from t_expr force index(idx_w) where week(d,3)=52")
			session.MustQuery("select id from t_expr force index(idx_w) where week(d,3)=52").Check(testkit.Rows("1"))
			session.MustExec("admin check table t_expr")
		}
	}

	t.Run("LiteralCollation", func(t *testing.T) {
		for _, weekExpr := range []string{"week(d,3)", "week(d)"} {
			t.Run(weekExpr, func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("set names utf8mb4 collate utf8mb4_general_ci")
				tk.MustExec("set default_week_format=3")
				tk.MustExec("drop table if exists t_expr_collation")
				tk.MustExec(fmt.Sprintf("create table t_expr_collation(id int primary key, d date, unique key uk((concat(%s, if(id=1, 'A', 'a')))))", weekExpr))
				tk.MustExec("insert into t_expr_collation values (1,'2023-01-01')")
				tk.MustGetErrCode("insert into t_expr_collation values (2,'2023-01-01')", errno.ErrDupEntry)
				tbl := external.GetTableByName(t, tk, "test", "t_expr_collation")
				require.Equal(t, "utf8mb4_general_ci", tbl.Meta().Columns[2].GetCollate())
				tk.MustQuery("select id from t_expr_collation").Check(testkit.Rows("1"))
				tk.MustExec("admin check table t_expr_collation")
			})
		}
	})

	t.Run("CastCollation", func(t *testing.T) {
		for _, weekExpr := range []string{"week(d,3)", "week(d)"} {
			for _, castExpr := range []string{"cast(if(id=1, 'A', 'a') as char)", "convert(if(id=1, 'A', 'a'), char)"} {
				t.Run(weekExpr+castExpr, func(t *testing.T) {
					tk := testkit.NewTestKit(t, store)
					tk.MustExec("use test")
					tk.MustExec("set names utf8mb4 collate utf8mb4_general_ci")
					tk.MustExec("set default_week_format=3")
					tk.MustExec("drop table if exists t_expr_cast_collation")
					tk.MustExec(fmt.Sprintf("create table t_expr_cast_collation(id int primary key, d date, unique key uk((concat(%s, %s))))", weekExpr, castExpr))
					tk.MustExec("insert into t_expr_cast_collation values (1,'2023-01-01')")
					tk.MustGetErrCode("insert into t_expr_cast_collation values (2,'2023-01-01')", errno.ErrDupEntry)
					tbl := external.GetTableByName(t, tk, "test", "t_expr_cast_collation")
					require.Equal(t, "utf8mb4_general_ci", tbl.Meta().Columns[2].GetCollate())
					tk.MustQuery("select id from t_expr_cast_collation").Check(testkit.Rows("1"))
					tk.MustExec("admin check table t_expr_cast_collation")
				})
			}
		}
	})
}

func TestSchemaNameAndTableNameInGeneratedExpr(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test")
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")

	tk.MustExec("create table t(a int, b int as (lower(test.t.a)))")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` int(11) GENERATED ALWAYS AS (lower(`a`)) VIRTUAL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	tk.MustExec("drop table t")
	tk.MustExec("create table t(a int)")
	tk.MustExec("alter table t add column b int as (lower(test.t.a))")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` int(11) GENERATED ALWAYS AS (lower(`a`)) VIRTUAL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	tk.MustGetErrCode("alter table t add index idx((lower(test.t1.a)))", errno.ErrBadField)

	tk.MustExec("drop table t")
	tk.MustGetErrCode("create table t(a int, b int as (lower(test1.t.a)))", errno.ErrWrongDBName)

	tk.MustExec("create table t(a int)")
	tk.MustGetErrCode("alter table t add column b int as (lower(test.t1.a))", errno.ErrWrongTableName)

	tk.MustExec("alter table t add column c int")
	tk.MustGetErrCode("alter table t modify column c int as (test.t1.a + 1) stored", errno.ErrWrongTableName)

	tk.MustExec("alter table t add column d int as (lower(test.T.a))")
	tk.MustExec("alter table t add column e int as (lower(Test.t.a))")
}

func TestParserIssue284(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@foreign_key_checks=0")
	tk.MustExec("create table test.t_parser_issue_284(c1 int not null primary key)")
	_, err := tk.Exec("create table test.t_parser_issue_284_2(id int not null primary key, c1 int not null, constraint foreign key (c1) references t_parser_issue_284(c1))")
	require.NoError(t, err)

	tk.MustExec("drop table test.t_parser_issue_284")
	tk.MustExec("drop table test.t_parser_issue_284_2")
}

func TestAddExpressionIndex(t *testing.T) {
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Instance.SlowThreshold = 10000
		conf.TiKVClient.AsyncCommit.SafeWindow = 0
		conf.TiKVClient.AsyncCommit.AllowedClockDrift = 0
		conf.Experimental.AllowsExpressionIndex = true
	})
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t;")

	tk.MustExec("create table t (a int, b real);")
	tk.MustExec("insert into t values (1, 2.1);")
	tk.MustExec("alter table t add index idx((a+b));")
	tk.MustQuery("SELECT * FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE WHERE table_name = 't'").Check(testkit.Rows())

	tblInfo, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	columns := tblInfo.Meta().Columns
	require.Equal(t, 3, len(columns))
	require.True(t, columns[2].Hidden)

	tk.MustQuery("select * from t;").Check(testkit.Rows("1 2.1"))

	tk.MustExec("alter table t add index idx_multi((a+b),(a+1), b);")
	tblInfo, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	columns = tblInfo.Meta().Columns
	require.Equal(t, 5, len(columns))
	require.True(t, columns[3].Hidden)
	require.True(t, columns[4].Hidden)

	tk.MustQuery("select * from t;").Check(testkit.Rows("1 2.1"))

	tk.MustExec("alter table t drop index idx;")
	tblInfo, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	columns = tblInfo.Meta().Columns
	require.Equal(t, 4, len(columns))

	tk.MustQuery("select * from t;").Check(testkit.Rows("1 2.1"))

	tk.MustExec("alter table t drop index idx_multi;")
	tblInfo, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	columns = tblInfo.Meta().Columns
	require.Equal(t, 2, len(columns))

	tk.MustQuery("select * from t;").Check(testkit.Rows("1 2.1"))

	// Issue #26371
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1(a int, b int, primary key(a, b) clustered)")
	tk.MustExec("alter table t1 add index idx((a+1))")

	// Issue #17111
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 (a varchar(10), b varchar(10));")
	tk.MustExec("alter table t1 add unique index ei_ab ((concat(a, b)));")
	tk.MustExec("alter table t1 alter index ei_ab invisible;")

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, key((a+1)), key((a+2)), key idx((a+3)), key((a+4)));")
	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE t (A INT, B INT, UNIQUE KEY ((A * 2)));")

	// Test experiment switch.
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Experimental.AllowsExpressionIndex = false
	})
	tk.MustGetErrMsg("create index d on t((repeat(a, 2)))", "[ddl:8200]Unsupported creating expression index containing unsafe functions without allow-expression-index in config")
	tk.MustGetErrMsg("create table t(a char(10), key ((repeat(a, 2))));", "[ddl:8200]Unsupported creating expression index containing unsafe functions without allow-expression-index in config")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a char(10), key ((lower(a))))")
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Experimental.AllowsExpressionIndex = true
	})
}

func queryIndexOnTable(dbName, tableName string) string {
	return fmt.Sprintf("select distinct index_name, is_visible from information_schema.statistics where table_schema = '%s' and table_name = '%s' order by index_name", dbName, tableName)
}

func TestDropColumnWithCompositeIndex(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	query := queryIndexOnTable("drop_composite_index_test", "t_drop_column_with_comp_idx")
	tk.MustExec("create database if not exists drop_composite_index_test")
	tk.MustExec("use drop_composite_index_test")
	tk.MustExec("create table t_drop_column_with_comp_idx(a int, b int, c int)")
	defer tk.MustExec("drop table if exists t_drop_column_with_comp_idx")
	tk.MustExec("create index idx_bc on t_drop_column_with_comp_idx(b, c)")
	tk.MustExec("create index idx_b on t_drop_column_with_comp_idx(b)")
	tk.MustGetErrMsg("alter table t_drop_column_with_comp_idx drop column b",
		"[ddl:8200]can't drop column b with composite index covered or Primary Key covered now")
	tk.MustQuery(query).Check(testkit.Rows("idx_b YES", "idx_bc YES"))
	tk.MustExec("alter table t_drop_column_with_comp_idx alter index idx_bc invisible")
	tk.MustExec("alter table t_drop_column_with_comp_idx alter index idx_b invisible")
	tk.MustGetErrMsg("alter table t_drop_column_with_comp_idx drop column b",
		"[ddl:8200]can't drop column b with composite index covered or Primary Key covered now")
	tk.MustQuery(query).Check(testkit.Rows("idx_b NO", "idx_bc NO"))
}

func TestDropColumnWithIndex(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_column_with_idx(a int, b int, c int)")
	defer tk.MustExec("drop table if exists t_drop_column_with_idx")
	tk.MustExec("create index idx on t_drop_column_with_idx(b)")
	tk.MustExec("alter table t_drop_column_with_idx drop column b")
	query := queryIndexOnTable("test", "t_drop_column_with_idx")
	tk.MustQuery(query).Check(testkit.Rows())
}

func TestDropColumnWithAutoInc(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int auto_increment, c int, key(b))")
	tk.MustGetErrCode("alter table t drop column b", errno.ErrUnsupportedDDLOperation)
	tk.MustExec("set @@tidb_allow_remove_auto_inc = true")
	tk.MustExec("alter table t drop column b")
	query := queryIndexOnTable("test", "t")
	tk.MustQuery(query).Check(testkit.Rows())
	tk.MustExec("drop table t")

	tk.MustExec("create table t(a int auto_increment, b int, key(a, b))")
	tk.MustGetErrCode("alter table t drop column b", errno.ErrUnsupportedDDLOperation)
}

func TestDropColumnWithMultiIndex(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_column_with_idx(a int, b int, c int)")
	defer tk.MustExec("drop table if exists t_drop_column_with_idx")
	tk.MustExec("create index idx_1 on t_drop_column_with_idx(b)")
	tk.MustExec("create index idx_2 on t_drop_column_with_idx(b)")
	tk.MustExec("alter table t_drop_column_with_idx drop column b")
	query := queryIndexOnTable("test", "t_drop_column_with_idx")
	tk.MustQuery(query).Check(testkit.Rows())
}

func TestDropColumnsWithMultiIndex(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_columns_with_idx(a int, b int, c int)")
	defer tk.MustExec("drop table if exists t_drop_columns_with_idx")
	tk.MustExec("create index idx_1 on t_drop_columns_with_idx(b)")
	tk.MustExec("create index idx_2 on t_drop_columns_with_idx(b)")
	tk.MustExec("create index idx_3 on t_drop_columns_with_idx(c)")
	tk.MustExec("alter table t_drop_columns_with_idx drop column b, drop column c")
	query := queryIndexOnTable("test", "t_drop_columns_with_idx")
	tk.MustQuery(query).Check(testkit.Rows())
}

func TestAutoIncrementTableOption(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("drop database if exists test_auto_inc_table_opt;")
	tk.MustExec("create database test_auto_inc_table_opt;")
	tk.MustExec("use test_auto_inc_table_opt;")

	for _, str := range []string{"", " AUTO_ID_CACHE 1"} {
		// Empty auto_inc allocator should not cause error.
		tk.MustExec("create table t (a bigint primary key clustered) auto_increment = 10" + str)
		tk.MustExec("alter table t auto_increment = 10;")
		tk.MustExec("alter table t auto_increment = 12345678901234567890;")
		tk.MustExec("drop table t;")

		// Rebase the auto_inc allocator to a large integer should work.
		tk.MustExec("create table t (a bigint unsigned auto_increment, unique key idx(a))" + str)
		// Set auto_inc to negative is not supported
		err := tk.ExecToErr("alter table t auto_increment = -1;")
		require.Error(t, err)
		tk.MustExec("alter table t auto_increment = 12345678901234567890;")
		tk.MustExec("insert into t values ();")
		tk.MustQuery("select * from t;").Check(testkit.Rows("12345678901234567890"))
		tk.MustExec("drop table t;")
	}
}

func TestAutoIncrementForce(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("drop database if exists auto_inc_force;")
	tk.MustExec("create database auto_inc_force;")
	tk.MustExec("use auto_inc_force;")
	getNextGlobalID := func() uint64 {
		gidStr := tk.MustQuery("show table t next_row_id").Rows()[0][3]
		gid, err := strconv.ParseUint(gidStr.(string), 10, 64)
		require.NoError(t, err)
		return gid
	}

	// Rebase _tidb_row_id.
	tk.MustExec("create table t (a int)")
	tk.MustExec("alter table t force auto_increment = 2;")
	tk.MustExec("insert into t values (1),(2);")
	tk.MustQuery("select a, _tidb_rowid from t;").Check(testkit.Rows("1 2", "2 3"))
	// Cannot set next global ID to 0.
	tk.MustGetErrCode("alter table t force auto_increment = 0;", errno.ErrAutoincReadFailed)
	tk.MustExec("alter table t force auto_increment = 1;")
	require.Equal(t, uint64(1), getNextGlobalID())
	// inserting new rows can overwrite the existing data.
	tk.MustExec("insert into t values (3);")
	require.Equal(t, "[kv:1062]Duplicate entry '2' for key 't.PRIMARY'", tk.ExecToErr("insert into t values (3);").Error())
	tk.MustQuery("select a, _tidb_rowid from t;").Check(testkit.Rows("3 1", "1 2", "2 3"))
	tk.MustExec("drop table if exists t;")

	// Rebase auto_increment.
	tk.MustExec("create table t (a int primary key auto_increment, b int)")
	tk.MustExec("insert into t values (1, 1);")
	tk.MustExec("insert into t values (100000000, 1);")
	tk.MustExec("delete from t where a = 100000000;")
	require.Greater(t, getNextGlobalID(), uint64(100000000))
	// Cannot set next global ID to 0.
	tk.MustGetErrCode("alter table t /*T![force_inc] force */ auto_increment = 0;", errno.ErrAutoincReadFailed)
	tk.MustExec("alter table t /*T![force_inc] force */ auto_increment = 2;")
	require.Equal(t, uint64(2), getNextGlobalID())
	tk.MustExec("insert into t(b) values (2);")
	tk.MustQuery("select a, b from t;").Check(testkit.Rows("1 1", "2 2"))
	tk.MustExec("drop table if exists t;")

	// Rebase auto_random.
	tk.MustExec("create table t (a bigint primary key auto_random(5))")
	tk.MustExec("insert into t values ();")
	tk.MustExec("set @@allow_auto_random_explicit_insert = true")
	tk.MustExec("insert into t values (100000000);")
	tk.MustExec("delete from t where a = 100000000;")
	require.Greater(t, getNextGlobalID(), uint64(100000000))
	// Cannot set next global ID to 0.
	tk.MustGetErrCode("alter table t force auto_random_base = 0;", errno.ErrAutoincReadFailed)
	tk.MustExec("alter table t force auto_random_base = 2;")
	require.Equal(t, uint64(2), getNextGlobalID())
	tk.MustExec("insert into t values ();")
	tk.MustQuery("select (a & 3) from t order by 1;").Check(testkit.Rows("1", "2"))
	tk.MustExec("drop table if exists t;")

	// Change next global ID.
	tk.MustExec("create table t (a bigint primary key auto_increment)")
	tk.MustExec("insert into t values (1);")
	bases := []uint64{1, 65535, 10, math.MaxUint64, math.MaxInt64 + 1, 1, math.MaxUint64, math.MaxInt64, 2}
	lastBase := fmt.Sprintf("%d", bases[len(bases)-1])
	for _, b := range bases {
		fmt.Println("execute alter table force increment to ==", b)
		tk.MustExec(fmt.Sprintf("alter table t force auto_increment = %d;", b))
		require.Equal(t, b, getNextGlobalID())
	}
	tk.MustExec("insert into t values ();")
	tk.MustQuery("select a from t;").Check(testkit.Rows("1", lastBase))
	// Force alter unsigned int auto_increment column.
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a bigint unsigned primary key auto_increment)")
	for _, b := range bases {
		tk.MustExec(fmt.Sprintf("alter table t force auto_increment = %d;", b))
		require.Equal(t, b, getNextGlobalID())
		tk.MustExec("insert into t values ();")
		tk.MustQuery("select a from t;").Check(testkit.Rows(fmt.Sprintf("%d", b)))
		tk.MustExec("delete from t;")
	}
	tk.MustExec("drop table if exists t;")

	// Force alter with @@auto_increment_increment and @@auto_increment_offset.
	tk.MustExec("create table t(a int key auto_increment)")
	tk.MustExec("set @@auto_increment_offset=2;")
	tk.MustExec("set @@auto_increment_increment = 11;")
	tk.MustExec("insert into t values (500);")
	tk.MustExec("alter table t force auto_increment=100;")
	tk.MustExec("insert into t values (), ();")
	tk.MustQuery("select * from t;").Check(testkit.Rows("101", "112", "500"))
	tk.MustQuery("select * from t order by a;").Check(testkit.Rows("101", "112", "500"))
	tk.MustExec("drop table if exists t;")

	// Check for warning in case we can't set the auto_increment to the desired value
	tk.MustExec("create table t(a int primary key auto_increment)")
	tk.MustExec("insert into t values (200)")
	tk.MustQuery("show create table t").Check(testkit.Rows(
		"t CREATE TABLE `t` (\n" +
			"  `a` int(11) NOT NULL AUTO_INCREMENT,\n" +
			"  PRIMARY KEY (`a`) /*T![clustered_index] CLUSTERED */\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin AUTO_INCREMENT=5201"))
	tk.MustExec("alter table t auto_increment=100;")
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 Can't reset AUTO_INCREMENT to 100 without FORCE option, using 5201 instead"))
	tk.MustQuery("show create table t").Check(testkit.Rows(
		"t CREATE TABLE `t` (\n" +
			"  `a` int(11) NOT NULL AUTO_INCREMENT,\n" +
			"  PRIMARY KEY (`a`) /*T![clustered_index] CLUSTERED */\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin AUTO_INCREMENT=5201"))
	tk.MustExec("drop table t")
}

func TestAutoRandomAllocatorMigration(t *testing.T) {
	store := testkit.CreateMockStore(t)
	readIDs := func(t *testing.T, tk *testkit.TestKit) model.AutoIDGroup {
		t.Helper()
		tbl := external.GetTableByName(t, tk, "test", "t")
		db, ok := domain.GetDomain(tk.Session()).InfoSchema().SchemaByName(ast.NewCIStr("test"))
		require.True(t, ok)
		txn, err := store.Begin()
		require.NoError(t, err)
		ids, err := meta.NewMutator(txn).GetAutoIDAccessors(db.ID, tbl.Meta().ID).Get()
		require.NoError(t, err)
		require.NoError(t, txn.Rollback())
		return ids
	}
	scenarios := []string{"rollback", "cancel", "publish", "stale-random-id"}
	if kerneltype.IsClassic() {
		scenarios = append(scenarios, "publish-v1")
	}
	for _, scenario := range scenarios {
		t.Run(scenario, func(t *testing.T) {
			if scenario == "publish-v1" {
				size := vardef.SchemaCacheSize.Swap(0)
				t.Cleanup(func() { vardef.SchemaCacheSize.Store(size) })
			}
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set @@tidb_allow_remove_auto_inc = true")
			tk.MustExec("create table t (id bigint primary key clustered auto_increment, v int) auto_id_cache=2")
			t.Cleanup(func() { tk.MustExec("drop table t") })
			tk.MustExec("insert into t(v) values (1),(1)")
			if scenario == "stale-random-id" || scenario == "publish" {
				randomID := int64(1 << 60)
				if scenario == "publish" {
					// A negative signed RandomID is replaced before the first allocation.
					randomID = -2
				}
				tbl := external.GetTableByName(t, tk, "test", "t")
				db, ok := domain.GetDomain(tk.Session()).InfoSchema().SchemaByName(ast.NewCIStr("test"))
				require.True(t, ok)
				require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
					ids := meta.NewMutator(txn).GetAutoIDAccessors(db.ID, tbl.Meta().ID)
					return ids.RandomID().Put(randomID)
				}))
			}
			before := readIDs(t, tk)
			const alter = "alter table t modify column id bigint auto_random(5)"
			switch scenario {
			case "publish", "publish-v1":
				v2, _ := infoschema.IsV2(domain.GetDomain(tk.Session()).InfoSchema())
				require.Equal(t, scenario == "publish", v2)
				tk.MustExec(alter + ", add column c int")
				require.Equal(t, before.RowID+1, readIDs(t, tk).RandomID)
				tk.MustExec("insert into t(v,c) values (2,3)")
				tk.MustQuery("select c from t where v=2").Check(testkit.Rows("3"))
				return
			case "stale-random-id":
				tk.MustGetErrCode(alter, errno.ErrInvalidAutoRandom)
			case "rollback":
				tk.MustGetErrCode(alter+", add unique index uv(v)", errno.ErrDupEntry)
			case "cancel":
				var fired atomic.Bool
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
					if job.Type == model.ActionModifyColumn && job.IsDone() {
						fired.Store(true)
						job.State = model.JobStateCancelled
					}
				})
				tk.MustGetErrCode("alter table t change column id id bigint auto_random(5)", errno.ErrCancelledDDLJob)
				require.True(t, fired.Load())
			}
			info := external.GetTableByName(t, tk, "test", "t").Meta()
			require.Zero(t, info.AutoRandomBits)
			require.True(t, mysql.HasAutoIncrementFlag(info.Columns[0].GetFlag()))
			require.Equal(t, before, readIDs(t, tk))
			tk.MustExec("insert into t(v) values (2),(3),(4)")
			tk.MustQuery("select count(*), min(id)>2 from t where v>1").Check(testkit.Rows("3 1"))
		})
	}
	const highID = 1 << 20
	for _, cache := range []int{1, 10} {
		for _, unsigned := range []bool{false, true} {
			colType := "bigint"
			incrementalBits := uint(58) // 63 signed bits minus AUTO_RANDOM(5).
			if unsigned {
				colType += " unsigned"
				incrementalBits++
			}
			for _, populated := range []bool{false, true} {
				t.Run(fmt.Sprintf("cache=%d/unsigned=%t/populated=%t", cache, unsigned, populated), func(t *testing.T) {
					tk := testkit.NewTestKit(t, store)
					tk.MustExec("use test")
					tk.MustExec("set @@tidb_allow_remove_auto_inc = true")
					tk.MustExec(fmt.Sprintf("create table t (id %s primary key clustered auto_increment, payload int) auto_id_cache=%d auto_increment=%d", colType, cache, highID))
					t.Cleanup(func() { tk.MustExec("drop table t") })
					if populated {
						tk.MustExec(fmt.Sprintf("insert into t values (1,10),(2,20),(%d,30)", highID*2))
						tk.MustExec(fmt.Sprintf("delete from t where id=%d", highID*2))
					}
					before := readIDs(t, tk)
					base := before.RowID
					if cache == 1 {
						base = before.IncrementID
					}
					require.GreaterOrEqual(t, base, int64(highID-1))
					if populated {
						// The durable high-water mark must survive deleting the largest ID.
						require.GreaterOrEqual(t, base, int64(highID*2))
					}
					position := ""
					if populated {
						position = " after payload"
					}
					tk.MustExec(fmt.Sprintf("alter table t modify column id %s auto_random(5)%s", colType, position))
					after := readIDs(t, tk)
					require.Equal(t, base+1, after.RandomID)
					if cache == 1 {
						require.Zero(t, after.IncrementID)
						require.Equal(t, before.RowID, after.RowID)
					} else {
						require.Zero(t, after.RowID)
						require.Equal(t, before.IncrementID, after.IncrementID)
					}

					other := testkit.NewTestKit(t, store)
					other.MustExec("use test")
					other.MustExec("insert into t(payload) values (30),(40)")
					tk.MustExec("insert into t(payload) values (50)")
					mask := (uint64(1) << incrementalBits) - 1
					tk.MustQuery(fmt.Sprintf("select count(*),count(distinct id),min(id & %d)>%d from t where payload>=30", mask, base)).Check(testkit.Rows("3 3 1"))
					if populated {
						tk.MustQuery("select id,payload from t where payload<30 order by id").Check(testkit.Rows("1 10", "2 20"))
						tk.MustQuery("select count(*) from t").Check(testkit.Rows("5"))
					} else {
						tk.MustQuery("select count(*) from t").Check(testkit.Rows("3"))
					}
					tk.MustExec("admin check table t")
				})
			}
		}
	}

	for _, cache := range []int{1, 10} {
		for _, multiSchema := range []bool{false, true} {
			t.Run(fmt.Sprintf("rejected/cache=%d/multiSchema=%t", cache, multiSchema), func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("set @@tidb_allow_remove_auto_inc = true")
				tk.MustExec(fmt.Sprintf("create table t (id bigint primary key clustered auto_increment, payload int, key ip(payload)) auto_id_cache=%d", cache))
				t.Cleanup(func() { tk.MustExec("drop table t") })
				tk.MustExec(fmt.Sprintf("insert into t values (1,10),(2,20),(%d,30)", highID))
				tk.MustExec(fmt.Sprintf("delete from t where id=%d", highID))
				before := readIDs(t, tk)
				beforeTable := external.GetTableByName(t, tk, "test", "t").Meta().Clone()

				alter := "alter table t modify column id bigint auto_random(5) after id"
				if multiSchema {
					alter += ", add column extra int"
				}
				tk.MustGetErrCode(alter, errno.ErrBadField)
				after := readIDs(t, tk)
				t.Logf("durable allocator IDs before=%+v after=%+v", before, after)
				require.Zero(t, after.RandomID)
				require.GreaterOrEqual(t, after.RowID, before.RowID)
				require.GreaterOrEqual(t, after.IncrementID, before.IncrementID)
				require.Equal(t, beforeTable, external.GetTableByName(t, tk, "test", "t").Meta())
				tk.MustQuery("select id,payload from t order by id").Check(testkit.Rows("1 10", "2 20"))

				other := testkit.NewTestKit(t, store)
				other.MustExec("use test")
				other.MustExec("insert into t(payload) values (40)")
				// Exhaust the existing allocator cache so a deleted durable counter
				// cannot be hidden by IDs already reserved before the rejected DDL.
				other.MustExec("insert into t(payload) values " + strings.Repeat("(50),", 5000) + "(50)")
				tk.MustExec("insert into t(payload) values (60)")
				tk.MustQuery(fmt.Sprintf("select count(*),count(distinct id),min(id)>%d from t where payload>=40", highID)).Check(testkit.Rows("5003 5003 1"))
				tk.MustQuery("select id,payload from t force index(ip) where payload<40 order by id").Check(testkit.Rows("1 10", "2 20"))
				tk.MustExec("admin check table t")
			})
		}
	}

	t.Run("max-uint64", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@tidb_allow_remove_auto_inc = true")
		tk.MustExec("create table t (id bigint unsigned primary key clustered auto_increment) auto_id_cache=1")
		t.Cleanup(func() { tk.MustExec("drop table t") })
		tk.MustExec("insert into t values (18446744073709551615)")
		before := readIDs(t, tk)
		require.Equal(t, int64(-1), before.IncrementID)
		tk.MustGetErrCode("alter table t modify column id bigint unsigned auto_random(5)", errno.ErrInvalidAutoRandom)
		require.Equal(t, before, readIDs(t, tk))
	})

	t.Run("negative-signed-source", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@tidb_allow_remove_auto_inc = true")
		tk.MustExec("create table t (id bigint primary key clustered auto_increment) auto_id_cache=2")
		t.Cleanup(func() { tk.MustExec("drop table t") })
		tk.MustExec("alter table t force auto_increment = 18446744073709551615")
		require.Equal(t, int64(-2), readIDs(t, tk).RowID)
		tk.MustExec("alter table t modify column id bigint auto_random(5)")
		tk.MustExec("insert into t values ()")
		tk.MustQuery("select id & ((1 << 58) - 1) from t").Check(testkit.Rows("1"))
	})

	for _, colType := range []string{"bigint", "bigint unsigned"} {
		t.Run("overflow/"+colType, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set @@tidb_allow_remove_auto_inc = true")
			tk.MustExec(fmt.Sprintf("create table t (id %s primary key clustered auto_increment, payload int) auto_id_cache=1", colType))
			t.Cleanup(func() { tk.MustExec("drop table t") })
			const overflowID = 1 << 60
			tk.MustExec(fmt.Sprintf("insert into t values (%d,10)", overflowID))
			before := readIDs(t, tk)
			tk.MustGetErrCode(fmt.Sprintf("alter table t modify column id %s auto_random(5)", colType), errno.ErrInvalidAutoRandom)
			after := readIDs(t, tk)
			require.Zero(t, after.RandomID)
			require.GreaterOrEqual(t, after.IncrementID, before.IncrementID)
			tbl := external.GetTableByName(t, tk, "test", "t")
			require.Zero(t, tbl.Meta().AutoRandomBits)
			require.True(t, mysql.HasAutoIncrementFlag(tbl.Meta().Columns[0].GetFlag()))
			tk.MustExec("insert into t(payload) values (20)")
			tk.MustQuery(fmt.Sprintf("select id=%d from t where payload=10", overflowID)).Check(testkit.Rows("1"))
			tk.MustQuery(fmt.Sprintf("select id>%d from t where payload=20", overflowID)).Check(testkit.Rows("1"))
			tk.MustExec("admin check table t")
		})
	}
}

func TestMultiSchemaChangeAllocatorReconcile(t *testing.T) {
	const autoRand5Mask = (uint64(1) << 58) - 1
	for _, useV2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("v2=%t", useV2), func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := testkit.NewTestKit(t, store)
			origCacheSize := tk.MustQuery("select @@global.tidb_schema_cache_size").Rows()[0][0]
			t.Cleanup(func() {
				tk.MustExec(fmt.Sprintf("set @@global.tidb_schema_cache_size = %v", origCacheSize))
			})
			if useV2 {
				tk.MustExec(fmt.Sprintf("set @@global.tidb_schema_cache_size = %d", 100<<20))
			} else {
				tk.MustExec("set @@global.tidb_schema_cache_size = 0")
			}
			tk.MustExec("use test")
			tk.MustExec("create table t_init_is_ver(id int)")
			tk.MustExec("drop table t_init_is_ver")
			isV2, _ := infoschema.IsV2(dom.InfoSchema())
			require.Equal(t, useV2, isV2)

			t.Run("narrow_auto_inc_signedness", func(t *testing.T) {
				subTK := testkit.NewTestKit(t, store)
				subTK.MustExec("use test")
				subTK.MustExec("set tidb_opt_write_row_id = 1")
				subTK.MustExec("create table t (b tinyint unsigned auto_increment unique) auto_id_cache=300")
				t.Cleanup(func() { subTK.MustExec("drop table if exists t") })
				subTK.MustExec("insert into t (_tidb_rowid, b) values (4, 1), (9223372036854775800, 2)")

				alloc := external.GetTableByName(t, subTK, "test", "t").
					Allocators(subTK.Session().GetTableCtx()).Get(autoid.RowIDAllocType)
				before, err := alloc.NextGlobalAutoID()
				require.NoError(t, err)
				require.Negative(t, before, "the reserved batch must cross MaxInt64")

				subTK.MustExec("alter table t modify column b tinyint auto_increment")
				subTK.MustExec("insert into t (b) values (3)")
				after, err := alloc.NextGlobalAutoID()
				require.NoError(t, err)
				require.GreaterOrEqual(t, uint64(after), uint64(before))
			})

			t.Run("auto_inc_to_auto_random", func(t *testing.T) {
				for _, cache := range []int{0, 1} {
					for _, tc := range []struct {
						name  string
						alter string
					}{
						{"add_column", "alter table t modify column id bigint auto_random(5), add column x int"},
						{"add_index_first", "alter table t add index idx_v(v), modify column id bigint auto_random(5)"},
					} {
						t.Run(fmt.Sprintf("cache=%d/%s", cache, tc.name), func(t *testing.T) {
							subTK := testkit.NewTestKit(t, store)
							subTK.MustExec("use test")
							subTK.MustExec("set @@tidb_allow_remove_auto_inc = true")
							cacheClause := ""
							if cache > 0 {
								cacheClause = fmt.Sprintf(" auto_id_cache=%d", cache)
							}
							subTK.MustExec("create table t (id bigint primary key clustered auto_increment, v int)" + cacheClause)
							t.Cleanup(func() { subTK.MustExec("drop table if exists t") })
							subTK.MustExec("insert into t(v) values (1), (2)")
							subTK.MustExec("insert into t values (100, 3)")
							subTK.MustExec(tc.alter)

							// Pre-fix this panicked with ERROR 1105 due to nil AutoRandomType allocator.
							subTK.MustExec("insert into t(v) values (4)")
							tbl := external.GetTableByName(t, subTK, "test", "t")
							allocs := tbl.Allocators(subTK.Session().GetTableCtx())
							require.Len(t, allocs.Allocs, 1)
							alloc := allocs.Get(autoid.AutoRandomType)
							require.NotNil(t, alloc)
							if cache == 1 {
								require.Positive(t, alloc.Base())
								require.Equal(t, alloc.Base(), alloc.End(), "auto_id_cache=1 must not reserve unused IDs")
							}
							subTK.MustQuery(fmt.Sprintf("select (id & %d) > 100 from t where v = 4", autoRand5Mask)).Check(testkit.Rows("1"))
							subTK.MustExec("insert into t(v) values (5)")
							subTK.MustQuery("select count(*) from t").Check(testkit.Rows("5"))
							subTK.MustExec("admin check table t")
						})
					}
				}
			})

			t.Run("dual_allocator_rebase_multi_schema", func(t *testing.T) {
				for _, cache := range []int{0, 1} {
					t.Run(fmt.Sprintf("cache=%d", cache), func(t *testing.T) {
						subTK := testkit.NewTestKit(t, store)
						subTK.MustExec("use test")
						cacheClause := ""
						if cache > 0 {
							cacheClause = fmt.Sprintf(" auto_id_cache=%d", cache)
						}
						subTK.MustExec("create table t (a bigint primary key clustered auto_random(5), b int auto_increment unique)" + cacheClause)
						t.Cleanup(func() { subTK.MustExec("drop table if exists t") })
						subTK.MustExec("insert into t values ()")
						subTK.MustQuery(fmt.Sprintf("select a & %d, b from t", autoRand5Mask)).Check(testkit.Rows("1 1"))

						beforeAutoRand := external.GetTableByName(t, subTK, "test", "t").
							Allocators(subTK.Session().GetTableCtx()).Get(autoid.AutoRandomType)
						require.NotNil(t, beforeAutoRand)

						subTK.MustExec("alter table t auto_increment = 3000000, add column x int")

						afterAllocs := external.GetTableByName(t, subTK, "test", "t").
							Allocators(subTK.Session().GetTableCtx())
						require.Len(t, afterAllocs.Allocs, 2)
						require.Same(t, beforeAutoRand, afterAllocs.Get(autoid.AutoRandomType))

						// Pre-fix this panicked with ERROR 1105 because AutoIncrement/RowID allocator was not rebuilt.
						subTK.MustExec("insert into t(x) values (10)")
						subTK.MustQuery(fmt.Sprintf("select a & %d, b from t where x = 10", autoRand5Mask)).Check(testkit.Rows("2 3000000"))
						subTK.MustExec("admin check table t")
					})
				}
			})

			t.Run("auto_random_rebase_and_cache_modify", func(t *testing.T) {
				subTK := testkit.NewTestKit(t, store)
				subTK.MustExec("use test")
				subTK.MustExec("create table t1 (a bigint primary key clustered auto_random(5), b int auto_increment unique) auto_id_cache=1")
				t.Cleanup(func() { subTK.MustExec("drop table if exists t1, t2") })
				subTK.MustExec("insert into t1 values ()")
				beforeAutoInc := external.GetTableByName(t, subTK, "test", "t1").
					Allocators(subTK.Session().GetTableCtx()).Get(autoid.AutoIncrementType)
				subTK.MustExec("alter table t1 auto_random_base = 3000000")
				afterAllocs := external.GetTableByName(t, subTK, "test", "t1").
					Allocators(subTK.Session().GetTableCtx())
				require.Same(t, beforeAutoInc, afterAllocs.Get(autoid.AutoIncrementType))
				subTK.MustExec("insert into t1 values ()")
				randAlloc := afterAllocs.Get(autoid.AutoRandomType)
				require.NotNil(t, randAlloc)
				require.Positive(t, randAlloc.Base())
				require.Equal(t, randAlloc.Base(), randAlloc.End(), "rebase auto_random_base must preserve auto_id_cache=1")
				subTK.MustQuery(fmt.Sprintf("select max(a & %d), max(b) from t1", autoRand5Mask)).Check(testkit.Rows("3000000 2"))

				subTK.MustExec("create table t2 (a bigint primary key clustered auto_random(5)) auto_id_cache=100")
				subTK.MustExec("insert into t2 values ()")
				subTK.MustExec("alter table t2 auto_id_cache = 5")
				subTK.MustExec("insert into t2 values ()")
				t2Allocs := external.GetTableByName(t, subTK, "test", "t2").
					Allocators(subTK.Session().GetTableCtx())
				require.Len(t, t2Allocs.Allocs, 1)
				t2Rand := t2Allocs.Get(autoid.AutoRandomType)
				require.NotNil(t, t2Rand)
				require.Equal(t, int64(4), t2Rand.End()-t2Rand.Base(), "alter auto_id_cache must rebuild auto_random allocator with new step")
				subTK.MustExec("admin check table t1")
				subTK.MustExec("admin check table t2")
			})

			t.Run("narrow_auto_inc_signedness_preserves_cache", func(t *testing.T) {
				subTK := testkit.NewTestKit(t, store)
				subTK.MustExec("use test")
				subTK.MustExec("create table t (id int primary key clustered, b tinyint auto_increment unique) auto_id_cache=300")
				t.Cleanup(func() { subTK.MustExec("drop table if exists t") })
				subTK.MustExec("insert into t(id) values (1)")
				beforeAlloc := external.GetTableByName(t, subTK, "test", "t").
					Allocators(subTK.Session().GetTableCtx()).Get(autoid.AutoIncrementType)
				subTK.MustExec("alter table t modify column b tinyint unsigned auto_increment")
				afterAlloc := external.GetTableByName(t, subTK, "test", "t").
					Allocators(subTK.Session().GetTableCtx()).Get(autoid.AutoIncrementType)
				require.NotSame(t, beforeAlloc, afterAlloc)
				subTK.MustExec("insert into t(id) values (2)")
				subTK.MustQuery("select id, b from t order by id").Check(testkit.Rows("1 1", "2 2"))
				require.Equal(t, beforeAlloc.End(), beforeAlloc.Base(), "old schema must exhaust the transferred batch")
				require.Equal(t, int64(2), afterAlloc.Base())
				subTK.MustExec("admin check table t")
			})

			t.Run("remove_large_unsigned_auto_inc_keeps_rowid_working", func(t *testing.T) {
				for _, warm := range []bool{false, true} {
					t.Run(fmt.Sprintf("warm=%t", warm), func(t *testing.T) {
						subTK := testkit.NewTestKit(t, store)
						subTK.MustExec("use test")
						subTK.MustExec("set @@tidb_allow_remove_auto_inc = true")
						subTK.MustExec("create table t (a bigint unsigned auto_increment unique)")
						t.Cleanup(func() { subTK.MustExec("drop table if exists t") })
						subTK.MustExec("alter table t auto_increment = 12345678901234567890")
						want := testkit.Rows("7")
						if warm {
							subTK.MustExec("insert into t values ()")
							want = testkit.Rows("7", "12345678901234567890")
						}
						subTK.MustExec("alter table t modify column a bigint unsigned not null")
						subTK.MustExec("insert into t values (7)")
						subTK.MustQuery("select a from t order by a").Check(want)
						subTK.MustExec("admin check table t")
					})
				}
			})
		})
	}
}

func TestAutoIncrementForceAutoIDCache(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("drop database if exists auto_inc_force;")
	tk.MustExec("create database auto_inc_force;")
	tk.MustExec("use auto_inc_force;")
	getNextGlobalID := func() uint64 {
		gidStr := tk.MustQuery("show table t next_row_id").Rows()[0][3]
		gid, err := strconv.ParseUint(gidStr.(string), 10, 64)
		require.NoError(t, err)
		return gid
	}

	// When AUTO_ID_CACHE is 1, row id and auto increment id use separate allocator, so the behaviour differs.
	// "Alter table t force auto_increment" has no effect on row id.
	tk.MustExec("create table t (a int) AUTO_ID_CACHE 1")
	tk.MustExec("alter table t force auto_increment = 2;")
	tk.MustExec("insert into t values (1),(2);")
	tk.MustQuery("select a, _tidb_rowid from t;").Check(testkit.Rows("1 1", "2 2"))
	// Cannot set next global ID to 0.
	tk.MustExec("alter table t force auto_increment = 0;")
	tk.MustExec("alter table t force auto_increment = 1;")
	tk.MustQuery("show table t next_row_id").Check(testkit.Rows(
		"auto_inc_force t _tidb_rowid 5001 _TIDB_ROWID",
	))

	// inserting new rows can overwrite the existing data.
	tk.MustExec("insert into t values (3);")
	tk.MustExec("insert into t values (3);")
	tk.MustQuery("select a, _tidb_rowid from t;").Check(testkit.Rows("1 1", "2 2", "3 5001", "3 5002"))
	tk.MustExec("drop table if exists t;")

	// Rebase auto_increment.
	tk.MustExec("create table t (a int primary key auto_increment, b int) AUTO_ID_CACHE 1")
	tk.MustExec("insert into t values (1, 1);")
	tk.MustExec("insert into t values (100000000, 1);")
	tk.MustExec("delete from t where a = 100000000;")
	tk.MustQuery("show table t next_row_id").Check(testkit.Rows(
		"auto_inc_force t a 100000001 AUTO_INCREMENT",
	))
	// Cannot set next global ID to 0.
	tk.MustGetErrCode("alter table t /*T![force_inc] force */ auto_increment = 0;", errno.ErrAutoincReadFailed)
	tk.MustExec("alter table t /*T![force_inc] force */ auto_increment = 2;")
	tk.MustQuery("show table t next_row_id").Check(testkit.Rows(
		"auto_inc_force t a 2 AUTO_INCREMENT",
	))

	tk.MustExec("insert into t(b) values (2);")
	tk.MustQuery("select a, b from t;").Check(testkit.Rows("1 1", "2 2"))
	tk.MustExec("drop table if exists t;")

	// Rebase auto_random.
	tk.MustExec("create table t (a bigint primary key auto_random(5)) AUTO_ID_CACHE 1")
	tk.MustExec("insert into t values ();")
	tk.MustExec("set @@allow_auto_random_explicit_insert = true")
	tk.MustExec("insert into t values (100000000);")
	tk.MustExec("delete from t where a = 100000000;")
	require.Greater(t, getNextGlobalID(), uint64(100000000))
	// Cannot set next global ID to 0.
	tk.MustGetErrCode("alter table t force auto_random_base = 0;", errno.ErrAutoincReadFailed)
	tk.MustExec("alter table t force auto_random_base = 2;")
	require.Equal(t, uint64(2), getNextGlobalID())
	tk.MustExec("insert into t values ();")
	tk.MustQuery("select (a & 3) from t order by 1;").Check(testkit.Rows("1", "2"))
	tk.MustExec("drop table if exists t;")

	// Converting AUTO_INCREMENT to AUTO_RANDOM must migrate the separate
	// auto-increment allocator used by AUTO_ID_CACHE=1.
	tk.MustExec("set @@tidb_allow_remove_auto_inc = true")
	tk.MustExec("create table t (id bigint primary key auto_increment, payload varchar(10)) auto_id_cache=1")
	for range 64 {
		tk.MustExec("insert into t(payload) values ('old')")
	}
	tbl := external.GetTableByName(t, tk, "auto_inc_force", "t")
	db, ok := domain.GetDomain(tk.Session()).InfoSchema().SchemaByName(ast.NewCIStr("auto_inc_force"))
	require.True(t, ok)
	txn, err := store.Begin()
	require.NoError(t, err)
	ids, err := meta.NewMutator(txn).GetAutoIDAccessors(db.ID, tbl.Meta().ID).Get()
	require.NoError(t, err)
	require.NoError(t, txn.Rollback())
	require.Equal(t, int64(0), ids.RowID)
	require.GreaterOrEqual(t, ids.IncrementID, int64(64))
	oldAutoIncBase := ids.IncrementID
	tk.MustExec("alter table t modify column id bigint auto_random(1)")
	txn, err = store.Begin()
	require.NoError(t, err)
	ids, err = meta.NewMutator(txn).GetAutoIDAccessors(db.ID, tbl.Meta().ID).Get()
	require.NoError(t, err)
	require.NoError(t, txn.Rollback())
	require.Equal(t, int64(0), ids.IncrementID)
	require.Equal(t, oldAutoIncBase+1, ids.RandomID)
	tk.MustExec("insert into t(payload) values ('new')")
	tk.MustQuery("select count(*) from t where payload = 'old'").Check(testkit.Rows("64"))
	tk.MustQuery(fmt.Sprintf("select (id & 4611686018427387903) > %d from t where payload = 'new'", oldAutoIncBase)).Check(testkit.Rows("1"))
	tk.MustExec("drop table t")

	// Change next global ID.
	tk.MustExec("create table t (a bigint primary key auto_increment) AUTO_ID_CACHE 1")
	tk.MustExec("insert into t values (1);")
	bases := []uint64{1, 65535, 10, math.MaxUint64, math.MaxInt64 + 1, 1, math.MaxUint64, math.MaxInt64, 2}
	lastBase := fmt.Sprintf("%d", bases[len(bases)-1])
	for _, b := range bases {
		fmt.Println("execute alter table force increment to ==", b)
		tk.MustExec(fmt.Sprintf("alter table t force auto_increment = %d;", b))
		tk.MustQuery("show table t next_row_id").Check(testkit.Rows(
			fmt.Sprintf("auto_inc_force t a %d AUTO_INCREMENT", b),
		))
	}
	tk.MustExec("insert into t values ();")
	tk.MustQuery("select a from t;").Check(testkit.Rows("1", lastBase))
	// Force alter unsigned int auto_increment column.
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a bigint unsigned primary key auto_increment) AUTO_ID_CACHE 1")
	for _, b := range bases {
		tk.MustExec(fmt.Sprintf("alter table t force auto_increment = %d;", b))
		tk.MustQuery("show table t next_row_id").Check(testkit.Rows(
			fmt.Sprintf("auto_inc_force t a %d AUTO_INCREMENT", b),
		))
		if b != math.MaxUint64 {
			tk.MustExec("insert into t values ();")
			tk.MustQuery("select a from t;").Check(testkit.Rows(fmt.Sprintf("%d", b)))
		} else {
			tk.MustExecToErr("insert into t values ();")
		}
		tk.MustExec("delete from t;")
	}
	tk.MustExec("drop table if exists t;")

	// Force alter with @@auto_increment_increment and @@auto_increment_offset.
	tk.MustExec("create table t(a int key auto_increment) AUTO_ID_CACHE 1")
	tk.MustExec("set @@auto_increment_offset=2;")
	tk.MustExec("set @@auto_increment_increment = 11;")
	tk.MustExec("insert into t values (500);")
	tk.MustExec("alter table t force auto_increment=100;")
	tk.MustExec("insert into t values (), ();")
	tk.MustQuery("select * from t;").Check(testkit.Rows("101", "112", "500"))
	tk.MustQuery("select * from t order by a;").Check(testkit.Rows("101", "112", "500"))
	tk.MustExec("drop table if exists t;")

	// Check for warning in case we can't set the auto_increment to the desired value
	tk.MustExec("create table t(a int primary key auto_increment) AUTO_ID_CACHE 1")
	tk.MustExec("insert into t values (200)")
	tk.MustQuery("show create table t").Check(testkit.Rows(
		"t CREATE TABLE `t` (\n" +
			"  `a` int(11) NOT NULL AUTO_INCREMENT,\n" +
			"  PRIMARY KEY (`a`) /*T![clustered_index] CLUSTERED */\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin AUTO_INCREMENT=201 /*T![auto_id_cache] AUTO_ID_CACHE=1 */"))
	tk.MustExec("alter table t auto_increment=100;")
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 Can't reset AUTO_INCREMENT to 100 without FORCE option, using 201 instead"))
	tk.MustExec("insert into t values ()")
	tk.MustQuery("select * from t").Check(testkit.Rows("200", "211"))
	tk.MustQuery("show create table t").Check(testkit.Rows(
		"t CREATE TABLE `t` (\n" +
			"  `a` int(11) NOT NULL AUTO_INCREMENT,\n" +
			"  PRIMARY KEY (`a`) /*T![clustered_index] CLUSTERED */\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin AUTO_INCREMENT=212 /*T![auto_id_cache] AUTO_ID_CACHE=1 */"))
	tk.MustExec("drop table t")
}

func TestIssue20490(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("create table issue20490 (a int);")
	tk.MustExec("insert into issue20490(a) values(1);")
	tk.MustExec("alter table issue20490 add b int not null default 1;")
	tk.MustExec("insert into issue20490(a) values(2);")
	tk.MustExec("alter table issue20490 modify b int null;")
	tk.MustExec("insert into issue20490(a) values(3);")

	tk.MustQuery("select b from issue20490 order by a;").Check(testkit.Rows("1", "1", "<nil>"))
}

func TestIssue20741WithEnumField(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists issue20741")
	tk.MustExec("create table issue20741(id int primary key, c int)")
	tk.MustExec("insert into issue20741(id, c) values(1, 2), (2, 2)")
	tk.MustExec("alter table issue20741 add column cc enum('a', 'b', 'c', 'd') not null")
	tk.MustExec("update issue20741 set c=2 where id=1")
	tk.MustQuery("select * from issue20741").Check(testkit.Rows("1 2 a", "2 2 a"))
	tk.MustQuery("select * from issue20741 where cc = 0").Check(testkit.Rows())
	tk.MustQuery("select * from issue20741 where cc = 1").Check(testkit.Rows("1 2 a", "2 2 a"))
}

// TestDefaultValueIsLatin1 for issue #18977
func TestEnumAndSetDefaultValue(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	defer tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a enum(0x61, 'b') not null default 0x61, b set(0x61, 'b') not null default 0x61) character set latin1")
	tbl := external.GetTableByName(t, tk, "test", "t")
	require.Equal(t, "a", tbl.Meta().Columns[0].DefaultValue)
	require.Equal(t, "a", tbl.Meta().Columns[1].DefaultValue)

	tk.MustExec("drop table t")
	tk.MustExec("create table t (a enum(0x61, 'b') not null default 0x61, b set(0x61, 'b') not null default 0x61) character set utf8mb4")
	tbl = external.GetTableByName(t, tk, "test", "t")
	require.Equal(t, "a", tbl.Meta().Columns[0].DefaultValue)
	require.Equal(t, "a", tbl.Meta().Columns[1].DefaultValue)
}

func TestDuplicateErrorMessage(t *testing.T) {
	defer collate.SetNewCollationEnabledForTest(true)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	type testdata struct {
		types  []string
		values []string
	}
	tests := []testdata{
		{[]string{"int"}, []string{"1"}},
		{[]string{"datetime"}, []string{"'2020-01-01 00:00:00'"}},
		{[]string{"varchar(10)"}, []string{"'qwe'"}},
		{[]string{"enum('r', 'g', 'b')"}, []string{"'r'"}},
		{[]string{"int", "datetime", "varchar(10)", "enum('r', 'g', 'b')"}, []string{"1", "'2020-01-01 00:00:00'", "'qwe'", "'r'"}},
	}

	for _, newCollate := range []bool{false, true} {
		collate.SetNewCollationEnabledForTest(newCollate)
		for _, clusteredIndex := range []vardef.ClusteredIndexDefMode{vardef.ClusteredIndexDefModeOn, vardef.ClusteredIndexDefModeOff, vardef.ClusteredIndexDefModeIntOnly} {
			tk.Session().GetSessionVars().EnableClusteredIndex = clusteredIndex
			for _, t := range tests {
				tk.MustExec("drop table if exists t;")
				fields := make([]string, len(t.types))

				for i, tp := range t.types {
					fields[i] = fmt.Sprintf("a%d %s", i, tp)
				}
				tk.MustExec("create table t (id1 int, id2 varchar(10), " + strings.Join(fields, ",") + ",primary key(id1, id2)) " +
					"collate utf8mb4_general_ci " +
					"partition by range (id1) (partition p1 values less than (2), partition p2 values less than (maxvalue))")

				vals := strings.Join(t.values, ",")
				tk.MustExec(fmt.Sprintf("insert into t values (1, 'asd', %s), (1, 'dsa', %s)", vals, vals))
				for i := range t.types {
					fields[i] = fmt.Sprintf("a%d", i)
				}
				index := strings.Join(fields, ",")
				for i, val := range t.values {
					fields[i] = strings.Replace(val, "'", "", -1)
				}
				tk.MustGetErrMsg("alter table t add unique index t_idx(id1,"+index+")",
					fmt.Sprintf("[kv:1062]Duplicate entry '1-%s' for key 't.t_idx'", strings.Join(fields, "-")))
			}
		}
	}
}

func TestIssue22028(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t;")
	_, err := tk.Exec("create table t(a double(0, 0));")
	require.Equal(t, "[types:1439]Display width out of range for column 'a' (max = 255)", err.Error())

	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t(a double);")
	tk.MustGetErrMsg("ALTER TABLE t MODIFY COLUMN a DOUBLE(0,0);", "[types:1439]Display width out of range for column 'a' (max = 255)")
}

func TestCreateTemporaryTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t;")

	// Grammar error.
	tk.MustGetErrCode("create global temporary table t(a double(0, 0))", errno.ErrParse)
	tk.MustGetErrCode("create temporary table t(id int) on commit delete rows", errno.ErrParse)
	tk.MustGetErrCode("create temporary table t(id int) on commit preserve rows", errno.ErrParse)
	tk.MustGetErrCode("create table t(id int) on commit delete rows", errno.ErrParse)
	tk.MustGetErrCode("create table t(id int) on commit preserve rows", errno.ErrParse)

	// Not support yet.
	tk.MustGetErrCode("create global temporary table t (id int) on commit preserve rows", errno.ErrUnsupportedDDLOperation)

	// Engine type can be anyone, see https://github.com/pingcap/tidb/issues/28541.
	tk.MustExec("drop table if exists tengine")
	tk.MustExec("create global temporary table tengine (id int) engine = 'innodb' on commit delete rows")
	tk.MustExec("drop table if exists tengine")
	tk.MustExec("create global temporary table tengine (id int) engine = 'memory' on commit delete rows")
	tk.MustExec("drop table if exists tengine")
	tk.MustExec("create global temporary table tengine (id int) engine = 'myisam' on commit delete rows")
	tk.MustExec("drop table if exists tengine")
	tk.MustExec("create temporary table tengine (id int) engine = 'innodb'")
	tk.MustExec("drop table if exists tengine")
	tk.MustExec("create temporary table tengine (id int) engine = 'memory'")
	tk.MustExec("drop table if exists tengine")
	tk.MustExec("create temporary table tengine (id int) engine = 'myisam'")
	tk.MustExec("drop table if exists tengine")

	// Create local temporary table.
	tk.MustExec("create database tmp_db")
	tk.MustExec("use tmp_db")
	tk.MustExec("create temporary table t1 (id int)")
	// Create a normal table with the same name is ok.
	tk.MustExec("create table t1 (id int)")
	tk.MustExec("create temporary table tmp_db.t2 (id int)")
	tk.MustQuery("select * from t1") // No error
	tk.MustExec("drop database tmp_db")
	err := tk.ExecToErr("select * from t1")
	require.Error(t, err)
	// In MySQL, drop DB does not really drop the table, it's back!
	tk.MustExec("create database tmp_db")
	tk.MustExec("use tmp_db")
	tk.MustQuery("select * from t1") // No error

	// When local temporary table overlap the normal table, it takes a higher priority.
	tk.MustExec("create table overlap (id int)")
	tk.MustExec("create temporary table overlap (a int, b int)")
	err = tk.ExecToErr("insert into overlap values (1)") // column not match
	require.Error(t, err)
	tk.MustExec("insert into overlap values (1, 1)")

	// Check create local temporary table does not auto commit the transaction.
	// Normal DDL implies a commit, but create temporary does not.
	tk.MustExec("create table check_data (id int)")
	tk.MustExec("begin")
	tk.MustExec("insert into check_data values (1)")
	tk.MustExec("create temporary table a_local_temp_table (id int)")
	// Although "begin" take a infoschema snapshot, local temporary table inside txn should be always visible.
	tk.MustExec("show create table tmp_db.a_local_temp_table")
	tk.MustExec("rollback")
	tk.MustQuery("select * from check_data").Check(testkit.Rows())

	// Check create temporary table for if not exists
	tk.MustExec("create temporary table b_local_temp_table (id int)")
	err = tk.ExecToErr("create temporary table b_local_temp_table (id int)")
	require.True(t, infoschema.ErrTableExists.Equal(err))
	tk.MustExec("create temporary table if not exists b_local_temp_table (id int)")

	// Stale read see the local temporary table but can't read on it.
	tk.MustExec("START TRANSACTION READ ONLY AS OF TIMESTAMP NOW(3)")
	tk.MustGetErrMsg("select * from overlap", "can not stale read temporary table")
	tk.MustExec("rollback")

	// For mocktikv, safe point is not initialized, we manually insert it for snapshot to use.
	safePointName := "tikv_gc_safe_point"
	safePointValue := "20060102-15:04:05 -0700"
	safePointComment := "All versions after safe point can be accessed. (DO NOT EDIT)"
	updateSafePoint := fmt.Sprintf(`INSERT INTO mysql.tidb VALUES ('%[1]s', '%[2]s', '%[3]s')
	ON DUPLICATE KEY
	UPDATE variable_value = '%[2]s', comment = '%[3]s'`, safePointName, safePointValue, safePointComment)
	tk.MustExec(updateSafePoint)
}

func TestAccessLocalTmpTableAfterDropDB(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists tmpdb")
	tk.MustExec("create temporary table tmpdb.tmp(id int)")
	tk.MustExec("drop database tmpdb")

	tests := []struct {
		sql         string
		errcode     int
		result      []string
		queryResult []string
	}{
		{
			sql:    "insert into tmpdb.tmp values(1)",
			result: []string{"1"},
		},
		{
			sql:         "select * from tmpdb.tmp t1 join tmpdb.tmp t2 where t1.id=t2.id",
			queryResult: []string{"1 1"},
		},
		{
			sql:         "select (select id from tmpdb.tmp) id1, t1.id id2 from (select * from tmpdb.tmp) t1 where t1.id=1",
			queryResult: []string{"1 1"},
		},
		{
			sql:    "update tmpdb.tmp set id=2 where id=1",
			result: []string{"2"},
		},
		{
			sql:    "delete from tmpdb.tmp where id=2",
			result: []string{},
		},
		{
			sql:    "insert into tmpdb.tmp select 1 from dual",
			result: []string{"1"},
		},
		{
			sql:    "update tmpdb.tmp t1, tmpdb.tmp t2 set t1.id=2 where t1.id=t2.id",
			result: []string{"2"},
		},
		{
			sql:    "delete t1 from tmpdb.tmp t1 join tmpdb.tmp t2 where t1.id=t2.id",
			result: []string{},
		},
		{
			sql:     "admin check table tmpdb.tmp",
			errcode: errno.ErrOptOnTemporaryTable,
		},
		{
			sql:     "alter table tmpdb.tmp add column name char(10)",
			errcode: errno.ErrUnsupportedDDLOperation,
		},
	}

	executeTests := func() {
		tk.MustExec("truncate table tmpdb.tmp")
		for _, test := range tests {
			switch {
			case test.errcode != 0:
				tk.MustGetErrCode(test.sql, test.errcode)
			case test.queryResult != nil:
				tk.MustQuery(test.sql).Check(testkit.Rows(test.queryResult...))
			case test.result != nil:
				tk.MustExec(test.sql)
				tk.MustQuery("select * from tmpdb.tmp").Check(testkit.Rows(test.result...))
			default:
				tk.MustExec(test.sql)
			}
		}
	}

	executeTests()

	// Create the database again.
	tk.MustExec("create database tmpdb")
	executeTests()

	// Create another table in the database and drop the database again.
	tk.MustExec("create temporary table tmpdb.tmp2(id int)")
	tk.MustExec("drop database tmpdb")
	executeTests()
}

func TestAvoidCreateViewOnLocalTemporaryTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost", CurrentUser: true, AuthUsername: "root", AuthHostname: "%"}, nil, []byte("012345678901234567890"), nil)
	tk.MustExec("drop table if exists tt0")
	tk.MustExec("drop table if exists tt1")
	tk.MustExec("drop table if exists tt2")

	tk.MustExec("create table tt0 (a int, b int)")
	tk.MustExec("create view v0 as select * from tt0")
	tk.MustExec("create temporary table tt1 (a int, b int)")
	tk.MustExec("create temporary table tt2 (c int, d int)")

	checkCreateView := func() {
		err := tk.ExecToErr("create view v1 as select * from tt1")
		require.True(t, plannererrors.ErrViewSelectTemporaryTable.Equal(err))
		tk.MustGetErrMsg("select * from v1", "[schema:1146]Table 'test.v1' doesn't exist")

		err = tk.ExecToErr("create view v1 as select * from (select * from tt1) as tt")
		require.True(t, plannererrors.ErrViewSelectTemporaryTable.Equal(err))
		tk.MustGetErrMsg("select * from v1", "[schema:1146]Table 'test.v1' doesn't exist")

		err = tk.ExecToErr("create view v2 as select * from tt0 union select * from tt1")
		require.True(t, plannererrors.ErrViewSelectTemporaryTable.Equal(err))
		err = tk.ExecToErr("select * from v2")
		require.Error(t, err)
		require.Equal(t, "[schema:1146]Table 'test.v2' doesn't exist", err.Error())

		err = tk.ExecToErr("create view v3 as select * from tt0, tt1 where tt0.a = tt1.a")
		require.True(t, plannererrors.ErrViewSelectTemporaryTable.Equal(err))
		err = tk.ExecToErr("select * from v3")
		require.Error(t, err)
		require.Equal(t, "[schema:1146]Table 'test.v3' doesn't exist", err.Error())

		err = tk.ExecToErr("create view v4 as select a, (select count(1) from tt1 where tt1.a = tt0.a) as tt1a from tt0")
		require.True(t, plannererrors.ErrViewSelectTemporaryTable.Equal(err))
		tk.MustGetErrMsg("select * from v4", "[schema:1146]Table 'test.v4' doesn't exist")

		err = tk.ExecToErr("create view v5 as select a, (select count(1) from tt1 where tt1.a = 1) as tt1a from tt0")
		require.True(t, plannererrors.ErrViewSelectTemporaryTable.Equal(err))
		tk.MustGetErrMsg("select * from v5", "[schema:1146]Table 'test.v5' doesn't exist")

		err = tk.ExecToErr("create view v6 as select * from tt0 where tt0.a=(select max(tt1.b) from tt1)")
		require.True(t, plannererrors.ErrViewSelectTemporaryTable.Equal(err))
		tk.MustGetErrMsg("select * from v6", "[schema:1146]Table 'test.v6' doesn't exist")

		err = tk.ExecToErr("create view v7 as select * from tt0 where tt0.b=(select max(tt1.b) from tt1 where tt0.a=tt1.a)")
		require.True(t, plannererrors.ErrViewSelectTemporaryTable.Equal(err))
		tk.MustGetErrMsg("select * from v7", "[schema:1146]Table 'test.v7' doesn't exist")

		err = tk.ExecToErr("create or replace view v0 as select * from tt1")
		require.True(t, plannererrors.ErrViewSelectTemporaryTable.Equal(err))
	}

	checkCreateView()
	tk.MustExec("create temporary table tt0 (a int, b int)")
	tk.MustExec("create table tt1 (a int, b int)")
	tk.MustExec("create table tt2 (c int, d int)")
	tk.MustExec("create view vv as select * from v0")
	checkCreateView()
}

func TestDropTemporaryTable(t *testing.T) {
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Instance.SlowThreshold = 10000
		conf.TiKVClient.AsyncCommit.SafeWindow = 0
		conf.TiKVClient.AsyncCommit.AllowedClockDrift = 0
		conf.Experimental.AllowsExpressionIndex = true
	})
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Check drop temporary table(include meta data and real data.
	tk.MustExec("create temporary table if not exists b_local_temp_table (id int)")
	tk.MustQuery("select * from b_local_temp_table").Check(testkit.Rows())
	tk.MustExec("drop table b_local_temp_table")
	tk.MustGetErrMsg("select * from b_local_temp_table", "[schema:1146]Table 'test.b_local_temp_table' doesn't exist")
	// TODO: test drop real data

	// Check if we have a normal and local temporary table in the same db with the same name,
	// local temporary table should be dropped instead of the normal table.
	tk.MustExec("drop table if exists b_table_local_and_normal")
	tk.MustExec("create table if not exists b_table_local_and_normal (id int)")
	tk.MustExec("create temporary table if not exists b_table_local_and_normal (id int)")
	tk.MustQuery("select * from b_table_local_and_normal").Check(testkit.Rows())
	tk.MustExec("drop table b_table_local_and_normal")
	sequenceTable := external.GetTableByName(t, tk, "test", "b_table_local_and_normal")
	require.Equal(t, model.TempTableNone, sequenceTable.Meta().TempTableType)
	tk.MustExec("drop table if exists b_table_local_and_normal")
	tk.MustGetErrMsg("select * from b_table_local_and_normal", "[schema:1146]Table 'test.b_table_local_and_normal' doesn't exist")

	// Check dropping local temporary tables should not commit current transaction implicitly.
	tk.MustExec("drop table if exists check_data_normal_table")
	tk.MustExec("create table check_data_normal_table (id int)")
	defer tk.MustExec("drop table if exists check_data_normal_table")
	tk.MustExec("begin")
	tk.MustExec("insert into check_data_normal_table values (1)")
	tk.MustExec("create temporary table a_local_temp_table (id int)")
	tk.MustExec("create temporary table a_local_temp_table_1 (id int)")
	tk.MustExec("create temporary table a_local_temp_table_2 (id int)")
	tk.MustExec("show create table a_local_temp_table")
	tk.MustExec("show create table a_local_temp_table_1")
	tk.MustExec("show create table a_local_temp_table_2")
	tk.MustExec("drop table a_local_temp_table, a_local_temp_table_1, a_local_temp_table_2")
	tk.MustExec("rollback")
	tk.MustQuery("select * from check_data_normal_table").Check(testkit.Rows())

	// Check dropping local temporary and normal tables should commit current transaction implicitly.
	tk.MustExec("drop table if exists check_data_normal_table_1")
	tk.MustExec("create table check_data_normal_table_1 (id int)")
	defer tk.MustExec("drop table if exists check_data_normal_table_1")
	tk.MustExec("begin")
	tk.MustExec("insert into check_data_normal_table_1 values (1)")
	tk.MustExec("create temporary table a_local_temp_table (id int)")
	tk.MustExec("create temporary table a_local_temp_table_1 (id int)")
	tk.MustExec("create temporary table a_local_temp_table_2 (id int)")
	tk.MustExec("drop table if exists a_normal_table")
	tk.MustExec("create table a_normal_table (id int)")
	defer tk.MustExec("drop table if exists a_normal_table")
	tk.MustExec("show create table a_local_temp_table")
	tk.MustExec("show create table a_local_temp_table_1")
	tk.MustExec("show create table a_local_temp_table_2")
	tk.MustExec("show create table a_normal_table")
	tk.MustExec("drop table a_local_temp_table, a_local_temp_table_1, a_local_temp_table_2, a_normal_table")
	tk.MustExec("rollback")
	tk.MustQuery("select * from check_data_normal_table_1").Check(testkit.Rows("1"))

	// Check drop not exists table.
	tk.MustExec("create temporary table a_local_temp_table_3 (id int)")
	tk.MustExec("create temporary table a_local_temp_table_4 (id int)")
	tk.MustExec("create temporary table a_local_temp_table_5 (id int)")
	tk.MustExec("drop table if exists a_normal_table_2")
	tk.MustExec("create table a_normal_table_2 (id int)")
	defer tk.MustExec("drop table if exists a_normal_table_2")
	tk.MustGetErrMsg("drop table a_local_temp_table_3, a_local_temp_table_4, a_local_temp_table_5, a_normal_table_2, a_local_temp_table_6", "[schema:1051]Unknown table 'test.a_local_temp_table_6'")

	tk.MustExec("drop table if exists check_data_normal_table_3")
	tk.MustExec("create table check_data_normal_table_3 (id int)")
	defer tk.MustExec("drop table if exists check_data_normal_table_3")
	tk.MustExec("create temporary table a_local_temp_table_6 (id int)")
	tk.MustGetErrMsg("drop table check_data_normal_table_3, check_data_normal_table_7, a_local_temp_table_6", "[schema:1051]Unknown table 'test.check_data_normal_table_7'")

	// Check filter out data from removed local temp tables
	tk.MustExec("create temporary table a_local_temp_table_7 (id int)")
	ctx := tk.Session()
	require.Nil(t, sessiontxn.NewTxn(context.Background(), ctx))
	_, err := ctx.Txn(true)
	require.NoError(t, err)
	sessionVars := tk.Session().GetSessionVars()
	sessVarsTempTable := sessionVars.LocalTemporaryTables
	localTemporaryTable := sessVarsTempTable.(*infoschema.SessionTables)
	tbl, exist := localTemporaryTable.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("a_local_temp_table_7"))
	require.True(t, exist)
	tblInfo := tbl.Meta()
	tablePrefix := tablecodec.EncodeTablePrefix(tblInfo.ID)
	endTablePrefix := tablecodec.EncodeTablePrefix(tblInfo.ID + 1)

	tk.MustExec("insert into a_local_temp_table_7 values (0)")
	tk.MustExec("insert into a_local_temp_table_7 values (2)")
	tk.MustExec("begin")
	tk.MustExec("insert into a_local_temp_table_7 values (1)")
	tk.MustExec("drop table if exists a_local_temp_table_7")
	tk.MustExec("commit")

	tk.MustGetErrMsg("select * from a_local_temp_table_7", "[schema:1146]Table 'test.a_local_temp_table_7' doesn't exist")
	memData := sessionVars.TemporaryTableData
	iter, err := memData.Iter(tablePrefix, endTablePrefix)
	require.NoError(t, err)
	for iter.Valid() {
		key := iter.Key()
		if !bytes.HasPrefix(key, tablePrefix) {
			break
		}
		value := iter.Value()
		require.Equal(t, 0, len(value))
		_ = iter.Next()
	}
	require.False(t, iter.Valid())

	// Check drop not exists table in transaction.
	tk.MustExec("begin")
	tk.MustExec("create temporary table a_local_temp_table_8 (id int)")
	tk.MustGetErrMsg("drop table a_local_temp_table_8, a_local_temp_table_9_not_exist", "[schema:1051]Unknown table 'test.a_local_temp_table_9_not_exist'")
	tk.MustQuery("select * from a_local_temp_table_8").Check(testkit.Rows())
}

func TestTruncateLocalTemporaryTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t1, tn")
	tk.MustExec("create table t1 (id int)")
	tk.MustExec("create table tn (id int)")
	tk.MustExec("insert into t1 values(10), (11), (12)")
	tk.MustExec("create temporary table t1 (id int primary key auto_increment)")
	tk.MustExec("create temporary table t2 (id int primary key)")
	tk.MustExec("create database if not exists testt")
	tk.MustExec("create temporary table testt.t2 (id int)")

	// truncate table out of txn
	tk.MustExec("insert into t1 values(1), (2), (3)")
	tk.MustExec("insert into t2 values(4), (5), (6)")
	tk.MustExec("insert into testt.t2 values(7), (8), (9)")
	tk.MustExec("truncate table t1")
	tk.MustQuery("select * from t1").Check(testkit.Rows())
	tk.MustExec("insert into t1 values()")
	// auto_increment will be reset for truncate
	tk.MustQuery("select * from t1").Check(testkit.Rows("1"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("4", "5", "6"))
	tk.MustExec("truncate table t2")
	tk.MustQuery("select * from t2").Check(testkit.Rows())
	tk.MustQuery("select * from testt.t2").Check(testkit.Rows("7", "8", "9"))
	tk.MustExec("drop table t1")
	tk.MustQuery("select * from t1").Check(testkit.Rows("10", "11", "12"))
	tk.MustExec("create temporary table t1 (id int primary key auto_increment)")

	// truncate table with format dbName.tableName
	tk.MustExec("insert into t2 values(4), (5), (6)")
	tk.MustExec("insert into testt.t2 values(7), (8), (9)")
	tk.MustExec("truncate table testt.t2")
	tk.MustQuery("select * from testt.t2").Check(testkit.Rows())
	tk.MustQuery("select * from t2").Check(testkit.Rows("4", "5", "6"))
	tk.MustExec("truncate table test.t2")
	tk.MustQuery("select * from t2").Check(testkit.Rows())

	// truncate table in txn
	tk.MustExec("insert into t1 values(1), (2), (3)")
	tk.MustExec("insert into t2 values(4), (5), (6)")
	tk.MustExec("begin")
	tk.MustExec("insert into t1 values(11), (12)")
	tk.MustExec("insert into t2 values(24), (25)")
	tk.MustExec("delete from t1 where id=2")
	tk.MustExec("delete from t2 where id=4")
	tk.MustExec("truncate table t1")
	tk.MustQuery("select * from t1").Check(testkit.Rows())
	tk.MustExec("insert into t1 values()")
	// auto_increment will be reset for truncate
	tk.MustQuery("select * from t1").Check(testkit.Rows("1"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("5", "6", "24", "25"))

	// since transaction already committed by truncate, so query after rollback will get same result
	tk.MustExec("rollback")
	tk.MustQuery("select * from t1").Check(testkit.Rows("1"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("5", "6", "24", "25"))

	// truncate a temporary table will not effect the normal table with the same name
	tk.MustExec("drop table t1")
	tk.MustQuery("select * from t1").Check(testkit.Rows("10", "11", "12"))
	tk.MustExec("create temporary table t1 (id int primary key auto_increment)")

	// truncate temporary table will clear session data
	localTemporaryTables := tk.Session().GetSessionVars().LocalTemporaryTables.(*infoschema.SessionTables)
	tb1, exist := localTemporaryTables.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t1"))
	tbl1Info := tb1.Meta()
	tablePrefix := tablecodec.EncodeTablePrefix(tbl1Info.ID)
	endTablePrefix := tablecodec.EncodeTablePrefix(tbl1Info.ID + 1)
	require.True(t, exist)
	tk.MustExec("insert into t1 values(1), (2), (3)")
	tk.MustExec("begin")
	tk.MustExec("insert into t1 values(5), (6), (7)")
	tk.MustExec("truncate table t1")
	iter, err := tk.Session().GetSessionVars().TemporaryTableData.Iter(tablePrefix, endTablePrefix)
	require.NoError(t, err)
	for iter.Valid() {
		key := iter.Key()
		if !bytes.HasPrefix(key, tablePrefix) {
			break
		}
		value := iter.Value()
		require.Equal(t, 0, len(value))
		_ = iter.Next()
	}
	require.False(t, iter.Valid())

	// truncate after drop database should be successful
	tk.MustExec("create temporary table testt.t3 (id int)")
	tk.MustExec("insert into testt.t3 values(1)")
	tk.MustExec("drop database testt")
	tk.MustExec("truncate table testt.t3")
	tk.MustQuery("select * from testt.t3").Check(testkit.Rows())
}

func TestIssue29282(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk1 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists issue29828_t")
	tk.MustExec("create table issue29828_t (id int)")
	tk.MustExec("create temporary table issue29828_tmp(id int);")
	tk.MustExec("insert into issue29828_tmp values(1)")
	tk.MustExec("prepare stmt from 'insert into issue29828_t select * from issue29828_tmp';")
	tk.MustExec("execute stmt")
	tk.MustQuery("select *from issue29828_t").Check(testkit.Rows("1"))

	tk.MustExec("create temporary table issue29828_tmp1(id int);")
	tk.MustExec("insert into issue29828_tmp1 values(1)")
	tk.MustExec("begin pessimistic")
	tk.MustExec("prepare stmt1 from 'select * from issue29828_t for update union select * from issue29828_tmp1';")
	tk.MustQuery("execute stmt1").Check(testkit.Rows("1"))
	ch := make(chan struct{}, 1)
	tk1.MustExec("use test")
	tk1.MustExec("begin pessimistic")
	go func() {
		// This query should block.
		tk1.MustQuery("select * from issue29828_t where id = 1 for update;").Check(testkit.Rows("1"))
		ch <- struct{}{}
		tk1.MustExec("rollback")
	}()

	select {
	case <-time.After(100 * time.Millisecond):
		// Expected, query blocked, not finish within 100ms.
		tk.MustExec("rollback")
	case <-ch:
		// Unexpected, test fail.
		t.Fail()
	}

	// Wait the background query rollback
	select {
	case <-time.After(100 * time.Millisecond):
		t.Fail()
	case <-ch:
	}
}

// See https://github.com/pingcap/tidb/issues/29327
func TestEnumDefaultValue(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("CREATE TABLE `t1` (   `a` enum('','a','b') NOT NULL DEFAULT 'b' ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci;")
	tk.MustQuery("show create table t1").Check(testkit.Rows("t1 CREATE TABLE `t1` (\n" +
		"  `a` enum('','a','b') COLLATE utf8mb4_general_ci NOT NULL DEFAULT 'b'\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci"))
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("CREATE TABLE `t1` (   `a` enum('','a','b') NOT NULL DEFAULT 'b ' ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci;")
	tk.MustQuery("show create table t1").Check(testkit.Rows("t1 CREATE TABLE `t1` (\n" +
		"  `a` enum('','a','b') COLLATE utf8mb4_general_ci NOT NULL DEFAULT 'b'\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci"))
}

func TestDDLLastInfo(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test;`)
	lastDDLSQL := "select json_extract(@@tidb_last_ddl_info, '$.query'), json_extract(@@tidb_last_ddl_info, '$.seq_num')"
	tk.MustQuery(lastDDLSQL).Check(testkit.Rows("\"\" 0"))
	tk.MustExec("create table t(a int)")
	firstSequence := 0
	res := tk.MustQuery(lastDDLSQL)
	require.Len(t, res.Rows(), 1)
	require.Equal(t, "\"create table t(a int)\"", res.Rows()[0][0])
	var err error
	firstSequence, err = strconv.Atoi(fmt.Sprintf("%v", res.Rows()[0][1]))
	require.NoError(t, err)

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec(`use test;`)
	tk.MustExec("create table t2(a int)")
	tk.MustQuery(lastDDLSQL).Check(testkit.Rows(fmt.Sprintf("\"create table t2(a int)\" %d", firstSequence+1)))

	tk.MustExec("drop table t, t2")
	tk.MustQuery(lastDDLSQL).Check(testkit.Rows(fmt.Sprintf("\"drop table t, t2\" %d", firstSequence+3)))

	// owner change, sequence will be reset
	ch := make(chan struct{})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterSchedulerClose", func() {
		close(ch)
	})
	dom, err := session.GetDomain(store)
	require.NoError(t, err)
	require.NoError(t, dom.DDL().OwnerManager().ResignOwner(context.Background()))
	<-ch
	tk.MustExec("create table t(a int)")
	tk.MustQuery(lastDDLSQL).Check(testkit.Rows(fmt.Sprintf(`"create table t(a int)" %d`, 1)))
}

func TestDefaultCollationForUTF8MB4(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("set @@session.default_collation_for_utf8mb4='utf8mb4_general_ci';")
	tk.MustExec("drop table if exists t1, t2, t3, t4")
	tk.MustExec("create table t1 (b char(1) default null)")
	tk.MustQuery("show create table t1").Check(testkit.Rows("t1 CREATE TABLE `t1` (\n" +
		"  `b` char(1) DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustExec("create table t4 (b char(1) default null) engine=InnoDB default charset=utf8mb4")
	tk.MustQuery("show create table t4").Check(testkit.Rows("t4 CREATE TABLE `t4` (\n" +
		"  `b` char(1) COLLATE utf8mb4_general_ci DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci"))
	// test alter table ... character set
	tk.MustExec("create table t2 (b char(1) default null) engine=InnoDB default charset=utf8mb4 COLLATE utf8mb4_0900_ai_ci")
	tk.MustQuery("show create table t2").Check(testkit.Rows("t2 CREATE TABLE `t2` (\n" +
		"  `b` char(1) COLLATE utf8mb4_0900_ai_ci DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"))
	tk.MustExec("alter table t2 default character set utf8mb4;")
	tk.MustQuery("show create table t2").Check(testkit.Rows("t2 CREATE TABLE `t2` (\n" +
		"  `b` char(1) COLLATE utf8mb4_0900_ai_ci DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci"))
	tk.MustExec("alter table t2 add column c char(1);")
	tk.MustQuery("show create table t2").Check(testkit.Rows("t2 CREATE TABLE `t2` (\n" +
		"  `b` char(1) COLLATE utf8mb4_0900_ai_ci DEFAULT NULL,\n" +
		"  `c` char(1) COLLATE utf8mb4_general_ci DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci"))
	// test alter table ... convert to character set
	tk.MustExec("create table t3 (b char(1) default null) engine=InnoDB default charset=utf8mb4 COLLATE utf8mb4_0900_ai_ci")
	tk.MustQuery("show create table t3").Check(testkit.Rows("t3 CREATE TABLE `t3` (\n" +
		"  `b` char(1) COLLATE utf8mb4_0900_ai_ci DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"))
	tk.MustExec("alter table t3 convert to character set utf8mb4;")
	tk.MustQuery("show create table t3").Check(testkit.Rows("t3 CREATE TABLE `t3` (\n" +
		"  `b` char(1) COLLATE utf8mb4_general_ci DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci"))

	// test database character set
	tk.MustExec("drop database if exists dbx;")
	tk.MustExec("drop database if exists dby;")
	tk.MustExec("create database dbx DEFAULT CHARSET=utf8mb4;")
	tk.MustQuery("show create database dbx").Check(testkit.Rows(
		"dbx CREATE DATABASE `dbx` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci */"))
	tk.MustExec("create database dby DEFAULT CHARSET=utf8mb4 COLLATE utf8mb4_0900_ai_ci;")
	tk.MustQuery("show create database dby").Check(testkit.Rows(
		"dby CREATE DATABASE `dby` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci */"))
	tk.MustExec("ALTER DATABASE dby CHARACTER SET = 'utf8mb4'")
	tk.MustQuery("show create database dby").Check(testkit.Rows(
		"dby CREATE DATABASE `dby` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci */"))
}

func TestOptimizeTable(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())
	tk := testkit.NewTestKit(t, store)
	tk.MustGetErrMsg("optimize table t", "[ddl:8200]OPTIMIZE TABLE is not supported")
}

func TestIssue52680(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("create table issue52680 (id bigint primary key auto_increment) auto_id_cache=1;")
	tk.MustExec("insert into issue52680 values(default),(default);")
	tk.MustQuery("select * from issue52680").Check(testkit.Rows("1", "2"))

	is := dom.InfoSchema()
	ti, err := is.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("issue52680"))
	require.NoError(t, err)

	ddlutil.EmulatorGCDisable()
	defer ddlutil.EmulatorGCEnable()

	// For mocktikv, safe point is not initialized, we manually insert it for snapshot to use.
	safePointName := "tikv_gc_safe_point"
	safePointValue := "20060102-15:04:05 -0700"
	safePointComment := "All versions after safe point can be accessed. (DO NOT EDIT)"
	updateSafePoint := fmt.Sprintf(`INSERT INTO mysql.tidb VALUES ('%[1]s', '%[2]s', '%[3]s')
	ON DUPLICATE KEY
	UPDATE variable_value = '%[2]s', comment = '%[3]s'`, safePointName, safePointValue, safePointComment)
	tk.MustExec(updateSafePoint)

	testSteps := []struct {
		sql    string
		expect model.AutoIDGroup
	}{
		{sql: "", expect: model.AutoIDGroup{RowID: 0, IncrementID: 4000, RandomID: 0}},
		{sql: "drop table issue52680", expect: model.AutoIDGroup{RowID: 0, IncrementID: 0, RandomID: 0}},
		{sql: "recover table issue52680", expect: model.AutoIDGroup{RowID: 0, IncrementID: 4000, RandomID: 0}},
	}
	for _, step := range testSteps {
		if step.sql != "" {
			tk.MustExec(step.sql)
		}

		txn, err := store.Begin()
		require.NoError(t, err)
		m := meta.NewMutator(txn)
		idAcc := m.GetAutoIDAccessors(ti.DBID, ti.ID)
		ids, err := idAcc.Get()
		require.NoError(t, err)
		require.Equal(t, ids, step.expect)
		txn.Rollback()
	}

	tk.MustQuery("show table issue52680 next_row_id").Check(testkit.Rows(
		"test issue52680 id 3 AUTO_INCREMENT",
	))

	is = dom.InfoSchema()
	ti1, err := is.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("issue52680"))
	require.NoError(t, err)
	require.Equal(t, ti1.ID, ti.ID)

	tk.MustExec("insert into issue52680 values(default);")
	tk.MustQuery("select * from issue52680").Check(testkit.Rows("1", "2", "3"))
}

func TestCreateIndexWithChangeMaxIndexLength(t *testing.T) {
	store := testkit.CreateMockStore(t)
	originCfg := config.GetGlobalConfig()
	defer func() {
		config.StoreGlobalConfig(originCfg)
	}()

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionAddIndex {
			return
		}
		if job.SchemaState == model.StateNone {
			newCfg := *originCfg
			newCfg.MaxIndexLength = 1000
			config.StoreGlobalConfig(&newCfg)
		}
	})

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("create table t(id int, a json DEFAULT NULL, b varchar(2) DEFAULT NULL);")
	tk.MustGetErrMsg("CREATE INDEX idx_test on t ((cast(a as char(2000) array)),b);", "[ddl:1071]Specified key was too long (2000 bytes); max key length is 1000 bytes")
}
