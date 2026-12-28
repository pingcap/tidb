// Copyright 2023 PingCAP, Inc.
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

package loaddatatest

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/mydump"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/resourcemanager"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/gctuner"
	mockctx "github.com/pingcap/tidb/pkg/util/mock"
	semv1 "github.com/pingcap/tidb/pkg/util/sem"
	semv2 "github.com/pingcap/tidb/pkg/util/sem/v2"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
)

type testCase struct {
	data        []byte
	expected    []string
	expectedMsg string
}

func checkCases(
	tests []testCase,
	loadSQL string,
	t *testing.T,
	tk *testkit.TestKit,
	ctx sessionctx.Context,
	selectSQL, deleteSQL string,
) {
	for _, tt := range tests {
		var reader io.ReadCloser = mydump.NewStringReader(string(tt.data))
		var readerBuilder = executor.LoadDataReaderBuilder{
			Build: func(_ string) (
				r io.ReadCloser, err error,
			) {
				return reader, nil
			},
			Wg: &sync.WaitGroup{},
		}

		ctx.SetValue(executor.LoadDataReaderBuilderKey, readerBuilder)
		tk.MustExec(loadSQL)
		warnings := tk.Session().GetSessionVars().StmtCtx.GetWarnings()
		for _, w := range warnings {
			fmt.Printf("warnnig: %#v\n", w.Err.Error())
		}
		require.Equal(t, tt.expectedMsg, tk.Session().LastMessage(), tt.expected)
		tk.MustQuery(selectSQL).Check(testkit.RowsWithSep("|", tt.expected...))
		tk.MustExec(deleteSQL)
	}
}

func TestLoadDataInitParam(t *testing.T) {
	sctx := mockctx.NewContext()
	defer sctx.Close()

	tblInfo := &model.TableInfo{
		ID:    1,
		Name:  ast.NewCIStr("load_data_test"),
		State: model.StatePublic,
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("a"),
				Offset:    0,
				State:     model.StatePublic,
				FieldType: *types.NewFieldType(mysql.TypeVarchar),
			},
			{
				ID:        2,
				Name:      ast.NewCIStr("b"),
				Offset:    1,
				State:     model.StatePublic,
				FieldType: *types.NewFieldType(mysql.TypeVarchar),
			},
		},
	}
	tbl := tables.MockTableFromMeta(tblInfo)
	require.NotNil(t, tbl)
	tableName := &resolve.TableNameW{
		TableName: &ast.TableName{
			Schema: ast.NewCIStr("test"),
			Name:   ast.NewCIStr("load_data_test"),
		},
		DBInfo: &model.DBInfo{
			ID:   1,
			Name: ast.NewCIStr("test"),
		},
		TableInfo: tblInfo,
	}
	buildController := func(sql string) (*importer.LoadDataController, error) {
		node, err := parser.New().ParseOneStmt(sql, "", "")
		require.NoError(t, err)
		stmt, ok := node.(*ast.LoadDataStmt)
		require.True(t, ok)
		plan := &plannercore.LoadData{
			FileLocRef:         stmt.FileLocRef,
			OnDuplicate:        stmt.OnDuplicate,
			Path:               stmt.Path,
			Format:             stmt.Format,
			Table:              tableName,
			Charset:            stmt.Charset,
			Columns:            stmt.Columns,
			FieldsInfo:         stmt.FieldsInfo,
			LinesInfo:          stmt.LinesInfo,
			IgnoreLines:        stmt.IgnoreLines,
			ColumnAssignments:  stmt.ColumnAssignments,
			ColumnsAndUserVars: stmt.ColumnsAndUserVars,
		}
		importPlan, err := executor.NewPlanFromLoadDataPlan(sctx, plan)
		if err != nil {
			return nil, err
		}
		return importer.NewLoadDataController(importPlan, tbl, executor.ASTArgsFromPlan(plan))
	}
	assertErrorContains := func(sql string, contains string) {
		ld, err := buildController(sql)
		require.Nil(t, ld)
		require.ErrorContains(t, err, contains)
	}
	assertErrorIs := func(sql string, target error) {
		ld, err := buildController(sql)
		require.Nil(t, ld)
		require.ErrorIs(t, err, target)
	}
	assertValid := func(sql string) {
		ld, err := buildController(sql)
		require.NoError(t, err)
		require.NotNil(t, ld)
		defer ld.Close()
	}

	assertErrorIs("load data infile '' into table load_data_test",
		exeerrors.ErrLoadDataEmptyPath)
	assertErrorContains("load data infile '/a' into table load_data_test fields defined null by 'a' optionally enclosed",
		"must specify FIELDS [OPTIONALLY] ENCLOSED BY")
	assertErrorContains("load data infile '/a' into table load_data_test lines terminated by ''",
		"LINES TERMINATED BY is empty")
	assertErrorContains("load data infile '/a' into table load_data_test fields enclosed by 'a' terminated by 'a'",
		"must not be prefix of each other")

	// null def values
	testFunc := func(sql string, expectedNullDef []string, expectedNullOptEnclosed bool) {
		ld, err := buildController(sql)
		require.NoError(t, err)
		require.NotNil(t, ld)
		defer ld.Close()
		require.Equal(t, expectedNullDef, ld.FieldNullDef)
		require.Equal(t, expectedNullOptEnclosed, ld.NullValueOptEnclosed)
	}
	testFunc("load data local infile '/a' into table load_data_test",
		[]string{"\\N"}, false)
	testFunc("load data local infile '/a' into table load_data_test fields enclosed by ''",
		[]string{"\\N"}, false)
	testFunc("load data local infile '/a' into table load_data_test fields defined null by 'a'",
		[]string{"a", "\\N"}, false)
	testFunc("load data local infile '/a' into table load_data_test fields enclosed by 'b' defined null by 'a' optionally enclosed",
		[]string{"a", "\\N"}, true)
	testFunc("load data local infile '/a' into table load_data_test fields enclosed by 'b'",
		[]string{"NULL", "\\N"}, false)
	testFunc("load data local infile '/a' into table load_data_test fields enclosed by 'b' escaped by ''",
		[]string{"NULL"}, false)

	// positive case
	assertValid(
		"load data local infile '/a' format 'sql file' into table" +
			" load_data_test",
	)
	assertValid(
		"load data local infile '/a' into table load_data_test fields" +
			" terminated by 'a'",
	)
	assertValid(
		"load data local infile '/a' format 'delimited data' into" +
			" table load_data_test fields terminated by 'a'",
	)

	// According to https://dev.mysql.com/doc/refman/8.0/en/load-data.html , fixed-row format should be used when fields
	// terminated by '' and enclosed by ''. However, tidb doesn't support it yet and empty terminator leads to infinite
	// loop in `indexOfTerminator` (see https://github.com/pingcap/tidb/issues/33298).
	assertErrorIs("load data local infile '/tmp/nonexistence.csv' into table load_data_test fields terminated by ''",
		exeerrors.ErrLoadDataWrongFormatConfig)
	assertErrorIs("load data local infile '/tmp/nonexistence.csv' into table load_data_test fields terminated by '' enclosed by ''",
		exeerrors.ErrLoadDataWrongFormatConfig)
}

func TestLoadDataMissingDefaults(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set time_zone='+00:00'")
	tk.MustExec(`create table missing_defaults (
		id int primary key, a int not null default 100, b varchar(20) not null default 'fallback',
		d date not null default '2000-01-01', ts timestamp not null default '2000-01-01 01:02:03',
		n int, nullable_default int default 7, expr_default varchar(36) default (uuid()),
		generated_value int as (a+1), current_ts timestamp not null default current_timestamp)`)
	ctx := tk.Session().(sessionctx.Context)
	load := func(data, columns string) {
		ctx.SetValue(executor.LoadDataReaderBuilderKey, executor.LoadDataReaderBuilder{
			Build: func(string) (io.ReadCloser, error) { return mydump.NewStringReader(data), nil },
			Wg:    &sync.WaitGroup{},
		})
		tk.MustExec("load data local infile '/tmp/missing_defaults.csv' into table missing_defaults " + columns)
	}
	load("1\n2\n", "")
	tk.MustQuery("select id,a,b,d,ts,n,nullable_default,length(expr_default),generated_value from missing_defaults order by id").Check(testkit.Rows(
		"1 100 fallback 2000-01-01 2000-01-01 01:02:03 <nil> 7 36 101",
		"2 100 fallback 2000-01-01 2000-01-01 01:02:03 <nil> 7 36 101"))
	tk.MustQuery("select count(distinct expr_default) from missing_defaults").Check(testkit.Rows("2"))
	tk.MustQuery("select count(*) from missing_defaults where current_ts between current_timestamp - interval 1 minute and current_timestamp").Check(testkit.Rows("2"))
	// A mapped missing field gets its own default, independently of physical column order.
	tk.MustExec("set @missing=123")
	load("3\n", "(id,@missing,b,a) set n=ifnull(@missing,9)")
	tk.MustQuery("select a,b,n,generated_value from missing_defaults where id=3").Check(testkit.Rows("100 fallback 9 101"))
	// Explicit NULL and empty input remain different from an absent field.
	load("4\t\\N\t\n", "(id,nullable_default,b)")
	tk.MustQuery("select nullable_default,b='' from missing_defaults where id=4").Check(testkit.Rows("<nil> 1"))
	tk.MustExec("drop table missing_defaults")
	tk.MustExec("create table missing_defaults (id int primary key, a int not null, b varchar(10) not null, d date not null, seq int auto_increment unique)")
	load("1\n", "")
	tk.MustQuery("select id,a,b='',d,seq from missing_defaults").Check(testkit.Rows("1 0 1 0000-00-00 1"))
}

func TestLoadDataBinaryCharset(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tests := []struct {
		name, charset, binary, text, textHex string
	}{
		{"latin1_jpeg", "latin1", "\xff\xd8\xff\xe0", "\xe9", "C3A9"},
		{"latin1_invalid", "latin1", "\xa9J\x8f\xe5\xcc\xb1", "\xe9", "C3A9"},
		{"gbk_text", "gbk", "\xd6\xd0\xce\xc4", "\xd6\xd0\xce\xc4", "E4B8ADE69687"},
		{"gbk_png", "gbk", "\x89PNG\x1a", "\xd6\xd0\xce\xc4", "E4B8ADE69687"},
		{"gb18030", "gb18030", "\x81\x30\x81\x30", "\x81\x30\x81\x30", "C280"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			ctx := tk.Session().(sessionctx.Context)
			tk.MustExec("drop database if exists load_binary_charset")
			tk.MustExec("create database load_binary_charset character set " + tt.charset)
			tk.MustExec("use load_binary_charset")
			tk.MustExec(`create table t (id int primary key, img blob, sig varbinary(8),
				fixed binary(8), bits bit(16), txt varchar(32) character set utf8mb4 collate utf8mb4_bin)`)
			for _, charsetClause := range []string{"character set " + tt.charset, ""} {
				for _, reordered := range []bool{false, true} {
					data := fmt.Sprintf("1\t%s\t%s\t%s\t\xff\xfe\t%s\n", tt.binary, tt.binary, tt.binary, tt.text)
					columns := ""
					if reordered {
						data = fmt.Sprintf("%s\t%s\t\xff\xfe\t%s\t%s\t1\n", tt.binary, tt.text, tt.binary, tt.binary)
						columns = "(img,@text,bits,fixed,sig,id) set txt=@text"
					}
					ctx.SetValue(executor.LoadDataReaderBuilderKey, executor.LoadDataReaderBuilder{
						Build: func(string) (io.ReadCloser, error) { return mydump.NewStringReader(data), nil },
						Wg:    &sync.WaitGroup{},
					})
					tk.MustExec("load data local infile '/tmp/binary_charset.csv' into table t " + charsetClause + " " + columns)
					message := tk.Session().LastMessage()
					tk.MustQuery("select hex(img),hex(sig),hex(fixed),hex(bits),hex(txt) from t").Check(testkit.Rows(
						fmt.Sprintf("%X %X %X FFFE %s", tt.binary, tt.binary, tt.binary+string(make([]byte, 8-len(tt.binary))), tt.textHex)))
					require.Equal(t, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 0", message)
					tk.MustExec("delete from t")
				}
			}
			tk.MustExec("drop database load_binary_charset")
		})
	}
	t.Run("generated_column", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec(`create table binary_generated (id int, g int as (id+1), img blob,
			txt varchar(10) character set utf8mb4)`)
		checkCases([]testCase{{
			data:        []byte("1\tignored\t\x8f\t\xe9\n"),
			expected:    []string{"1|2|8F|C3A9"},
			expectedMsg: "Records: 1  Deleted: 0  Skipped: 0  Warnings: 0",
		}}, "load data local infile '/tmp/binary_charset.csv' into table binary_generated character set latin1",
			t, tk, tk.Session().(sessionctx.Context), "select id,g,hex(img),hex(txt) from binary_generated", "delete from binary_generated")
	})
}

func TestLoadData(t *testing.T) {
	trivialMsg := "Records: 1  Deleted: 0  Skipped: 0  Warnings: 0"
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	createSQL := `drop table if exists load_data_test;
		create table load_data_test (id int PRIMARY KEY AUTO_INCREMENT, c1 int, c2 varchar(255) default "def", c3 int);`
	err := tk.ExecToErr("load data local infile '/tmp/nonexistence.csv' into table load_data_test")
	require.Error(t, err)
	tk.MustExec(createSQL)
	err = tk.ExecToErr("load data infile '/tmp/nonexistence.csv' into table load_data_test")
	require.Error(t, err)
	loadSQL := "load data local infile '/tmp/nonexistence.csv' ignore into table load_data_test"
	ctx := tk.Session().(sessionctx.Context)

	deleteSQL := "delete from load_data_test"
	selectSQL := "select * from load_data_test;"

	sc := ctx.GetSessionVars().StmtCtx
	oldFlags := sc.TypeFlags()
	defer func() {
		sc.SetTypeFlags(oldFlags)
	}()
	sc.SetTypeFlags(oldFlags.WithIgnoreTruncateErr(false))
	// fields and lines are default, ReadOneBatchRows returns data is nil
	tests := []testCase{
		// In MySQL we have 4 warnings: 1*"Incorrect integer value: '' for column 'id' at row", 3*"Row 1 doesn't contain data for all columns"
		{[]byte("\n"), []string{"1|<nil>|def|<nil>"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 2"},
		{[]byte("\t\n"), []string{"2|0|def|<nil>"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 3"},
		{[]byte("3\t2\t3\t4\n"), []string{"3|2|3|4"}, trivialMsg},
		{[]byte("3*1\t2\t3\t4\n"), []string{"3|2|3|4"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
		{[]byte("4\t2\t\t3\t4\n"), []string{"4|2||3"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
		{[]byte("\t1\t2\t3\t4\n"), []string{"5|1|2|3"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 2"},
		{[]byte("6\t2\t3\n"), []string{"6|2|3|<nil>"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
		{[]byte("\t2\t3\t4\n\t22\t33\t44\n"), []string{"7|2|3|4", "8|22|33|44"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 2"},
		{[]byte("7\t2\t3\t4\n7\t22\t33\t44\n"), []string{"7|2|3|4"}, "Records: 2  Deleted: 0  Skipped: 1  Warnings: 1"},

		// outdated test but still increase AUTO_INCREMENT
		{[]byte("\t2\t3\t4"), []string{"9|2|3|4"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
		{[]byte("\t2\t3\t4\t5\n"), []string{"10|2|3|4"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 2"},
		{[]byte("\t2\t34\t5\n"), []string{"11|2|34|5"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
	}
	checkCases(tests, loadSQL, t, tk, ctx, selectSQL, deleteSQL)

	// lines starting symbol is "" and terminated symbol length is 2, ReadOneBatchRows returns data is nil
	loadSQL = "load data local infile '/tmp/nonexistence." +
		"csv' ignore into table load_data_test lines terminated by '||'"
	tests = []testCase{
		{[]byte("0\t2\t3\t4\t5||"), []string{"12|2|3|4"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
		{[]byte("1\t2\t3\t4\t5||"), []string{"1|2|3|4"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
		{[]byte("2\t2\t3\t4\t5||3\t22\t33\t44\t55||"),
			[]string{"2|2|3|4", "3|22|33|44"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 2"},
		{[]byte("3\t2\t3\t4\t5||4\t22\t33||"), []string{
			"3|2|3|4", "4|22|33|<nil>"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 2"},
		{[]byte("4\t2\t3\t4\t5||5\t22\t33||6\t222||"),
			[]string{"4|2|3|4", "5|22|33|<nil>", "6|222|def|<nil>"}, "Records: 3  Deleted: 0  Skipped: 0  Warnings: 3"},
		{[]byte("6\t2\t34\t5||"), []string{"6|2|34|5"}, trivialMsg},
	}
	checkCases(tests, loadSQL, t, tk, ctx, selectSQL, deleteSQL)

	// fields and lines aren't default, ReadOneBatchRows returns data is nil
	loadSQL = "load data local infile '/tmp/nonexistence.csv' " +
		`ignore into table load_data_test fields terminated by '\\' lines starting by 'xxx' terminated by '|!#^'`
	tests = []testCase{
		{[]byte("xxx|!#^"), []string{"13|<nil>|def|<nil>"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 2"},
		{[]byte("xxx\\|!#^"), []string{"14|0|def|<nil>"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 3"},
		{[]byte("xxx3\\2\\3\\4|!#^"), []string{"3|2|3|4"}, trivialMsg},
		{[]byte("xxx4\\2\\\\3\\4|!#^"), []string{"4|2||3"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
		{[]byte("xxx\\1\\2\\3\\4|!#^"), []string{"15|1|2|3"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 2"},
		{[]byte("xxx6\\2\\3|!#^"), []string{"6|2|3|<nil>"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
		{[]byte("xxx\\2\\3\\4|!#^xxx\\22\\33\\44|!#^"), []string{
			"16|2|3|4",
			"17|22|33|44"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 2"},
		{[]byte("\\2\\3\\4|!#^\\22\\33\\44|!#^xxx\\222\\333\\444|!#^"), []string{
			"18|222|333|444"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},

		{[]byte("xxx\\2\\3\\4"), []string{"19|2|3|4"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
		{[]byte("\\2\\3\\4|!#^"), []string{}, "Records: 0  Deleted: 0  Skipped: 0  Warnings: 0"},
		{[]byte("\\2\\3\\4|!#^xxx18\\22\\33\\44|!#^"),
			[]string{"18|22|33|44"}, trivialMsg},

		{[]byte("xxx10\\2\\3\\4|!#^"),
			[]string{"10|2|3|4"}, trivialMsg},
		{[]byte("10\\2\\3xxx11\\4\\5|!#^"),
			[]string{"11|4|5|<nil>"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
		{[]byte("xxx21\\2\\3\\4\\5|!#^"),
			[]string{"21|2|3|4"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
		{[]byte("xxx22\\2\\3\\4\\5|!#^xxx23\\22\\33\\44\\55|!#^"),
			[]string{"22|2|3|4", "23|22|33|44"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 2"},
		{[]byte("xxx23\\2\\3\\4\\5|!#^xxx24\\22\\33|!#^"),
			[]string{"23|2|3|4", "24|22|33|<nil>"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 2"},
		{[]byte("xxx24\\2\\3\\4\\5|!#^xxx25\\22\\33|!#^xxx26\\222|!#^"),
			[]string{"24|2|3|4", "25|22|33|<nil>", "26|222|def|<nil>"}, "Records: 3  Deleted: 0  Skipped: 0  Warnings: 3"},
		{[]byte("xxx25\\2\\3\\4\\5|!#^26\\22\\33|!#^xxx27\\222|!#^"),
			[]string{"25|2|3|4", "27|222|def|<nil>"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 2"},
		{[]byte("xxx\\2\\34\\5|!#^"), []string{"28|2|34|5"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
	}
	checkCases(tests, loadSQL, t, tk, ctx, selectSQL, deleteSQL)

	// TODO: not support it now
	// lines starting symbol is the same as terminated symbol, ReadOneBatchRows returns data is nil
	//ld.LinesInfo.Terminated = "xxx"
	//tests = []testCase{
	//	// data1 = nil, data2 != nil
	//	{[]byte("xxxxxx"), []string{"29|<nil>|<nil>|<nil>"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
	//	{[]byte("xxx3\\2\\3\\4xxx"), []string{"3|2|3|4"}, nil, trivialMsg},
	//	{[]byte("xxx\\2\\3\\4xxxxxx\\22\\33\\44xxx"),
	//		[]string{"30|2|3|4", "31|22|33|44"}, nil, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 2"},
	//
	//	// data1 != nil, data2 = nil
	//	{[]byte("xxx\\2\\3\\4"), nil, []string{"32|2|3|4"}, nil, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
	//
	//	// data1 != nil, data2 != nil
	//	{[]byte("xxx10\\2\\3"), []byte("\\4\\5xxx"), []string{"10|2|3|4"}, nil, trivialMsg},
	//	{[]byte("xxxxx10\\2\\3"), []byte("\\4\\5xxx"), []string{"33|2|3|4"}, nil, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
	//	{[]byte("xxx21\\2\\3\\4\\5xx"), []byte("x"), []string{"21|2|3|4"}, nil, trivialMsg},
	//	{[]byte("xxx32\\2\\3\\4\\5x"), []byte("xxxxx33\\22\\33\\44\\55xxx"),
	//		[]string{"32|2|3|4", "33|22|33|44"}, nil, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 0"},
	//	{[]byte("xxx33\\2\\3\\4\\5xxx"), []byte("xxx34\\22\\33xxx"),
	//		[]string{"33|2|3|4", "34|22|33|<nil>"}, nil, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 0"},
	//	{[]byte("xxx34\\2\\3\\4\\5xx"), []byte("xxxx35\\22\\33xxxxxx36\\222xxx"),
	//		[]string{"34|2|3|4", "35|22|33|<nil>", "36|222|<nil>|<nil>"}, nil, "Records: 3  Deleted: 0  Skipped: 0  Warnings: 0"},
	//
	//	// ReadOneBatchRows returns data isn't nil
	//	{[]byte("\\2\\3\\4xxxx"), nil, []byte("xxxx"), "Records: 0  Deleted: 0  Skipped: 0  Warnings: 0"},
	//	{[]byte("\\2\\3\\4xxx"), nil, []string{"37|<nil>|<nil>|<nil>"}, nil, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 1"},
	//	{[]byte("\\2\\3\\4xxxxxx11\\22\\33\\44xxx"), nil,
	//		[]string{"38|<nil>|<nil>|<nil>", "39|<nil>|<nil>|<nil>"}, nil, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 2"},
	//	{[]byte("xx10\\2\\3"), []byte("\\4\\5xxx"), nil, []byte("xxx"), "Records: 0  Deleted: 0  Skipped: 0  Warnings: 0"},
	//	{[]byte("xxx10\\2\\3"), []byte("\\4xxxx"), []string{"10|2|3|4"}, []byte("x"), trivialMsg},
	//	{[]byte("xxx10\\2\\3\\4\\5x"), []byte("xx11\\22\\33xxxxxx12\\222xxx"),
	//		[]string{"10|2|3|4", "40|<nil>|<nil>|<nil>"}, []byte("xxx"), "Records: 2  Deleted: 0  Skipped: 0  Warnings: 1"},
	//}
	//checkCases(tests, ld, t, tk, ctx, selectSQL, deleteSQL)

	// test line terminator in field quoter
	loadSQL = "load data local infile '/tmp/nonexistence.csv' " +
		"ignore into table load_data_test " +
		"fields terminated by '\\\\' enclosed by '\\\"' " +
		"lines starting by 'xxx' terminated by '\\n'"
	tests = []testCase{
		{[]byte("xxx1\\1\\\"2\n\"\\3\nxxx4\\4\\\"5\n5\"\\6"), []string{"1|1|2\n|3", "4|4|5\n5|6"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 0"},
	}
	checkCases(tests, loadSQL, t, tk, ctx, selectSQL, deleteSQL)

	loadSQL = "load data local infile '/tmp/nonexistence.csv' " +
		"ignore into table load_data_test " +
		"fields terminated by '#' enclosed by '\\\"' " +
		"lines starting by 'xxx' terminated by '#\\n'"
	tests = []testCase{
		{[]byte("xxx1#\nxxx2#\n"), []string{"1|<nil>|def|<nil>", "2|<nil>|def|<nil>"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 2"},
		{[]byte("xxx1#2#3#4#\nnxxx2#3#4#5#\n"), []string{"1|2|3|4", "2|3|4|5"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 0"},
		{[]byte("xxx1#2#\"3#\"#\"4\n\"#\nxxx2#3#\"#4#\n\"#5#\n"), []string{"1|2|3#|4", "2|3|#4#\n|5"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 0"},
	}
	checkCases(tests, loadSQL, t, tk, ctx, selectSQL, deleteSQL)

	// TODO: now support it now
	//ld.LinesInfo.Terminated = "#"
	//ld.FieldsInfo.Terminated = "##"
	//ld.LinesInfo.Starting = ""
	//tests = []testCase{
	//	{[]byte("1#2#"), []string{"1|<nil>|<nil>|<nil>", "2|<nil>|<nil>|<nil>"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 0"},
	//	// TODO: WTF?
	//	{[]byte("1##2##3##4#2##3##4##5#"), []string{"1|2|3|4", "2|3|4|5"}, "Records: 14  Deleted: 0  Skipped: 3  Warnings: 9"},
	//	{[]byte("1##2##\"3##\"##\"4\n\"#2##3##\"##4#\"##5#"), []string{"1|2|3##|4", "2|3|##4#|5"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 0"},
	//}
	//checkCases(tests, ld, t, tk, ctx, selectSQL, deleteSQL)
}

func TestLoadDataEscape(t *testing.T) {
	trivialMsg := "Records: 1  Deleted: 0  Skipped: 0  Warnings: 0"
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test; drop table if exists load_data_test;")
	tk.MustExec("CREATE TABLE load_data_test (id INT NOT NULL PRIMARY KEY, value TEXT NOT NULL) CHARACTER SET utf8")
	loadSQL := "load data local infile '/tmp/nonexistence.csv' into table load_data_test"
	ctx := tk.Session().(sessionctx.Context)
	// test escape
	tests := []testCase{
		// data1 = nil, data2 != nil
		{[]byte("1\ta string\n"), []string{"1|a string"}, trivialMsg},
		{[]byte("2\tstr \\t\n"), []string{"2|str \t"}, trivialMsg},
		{[]byte("3\tstr \\n\n"), []string{"3|str \n"}, trivialMsg},
		{[]byte("4\tboth \\t\\n\n"), []string{"4|both \t\n"}, trivialMsg},
		{[]byte("5\tstr \\\\\n"), []string{"5|str \\"}, trivialMsg},
		{[]byte("6\t\\r\\t\\n\\0\\Z\\b\n"), []string{"6|" + string([]byte{'\r', '\t', '\n', 0, 26, '\b'})}, trivialMsg},
		{[]byte("7\trtn0ZbN\n"), []string{"7|" + string([]byte{'r', 't', 'n', '0', 'Z', 'b', 'N'})}, trivialMsg},
		{[]byte("8\trtn0Zb\\N\n"), []string{"8|" + string([]byte{'r', 't', 'n', '0', 'Z', 'b', 'N'})}, trivialMsg},
		{[]byte("9\ttab\\	tab\n"), []string{"9|tab	tab"}, trivialMsg},
	}
	deleteSQL := "delete from load_data_test"
	selectSQL := "select * from load_data_test;"
	checkCases(tests, loadSQL, t, tk, ctx, selectSQL, deleteSQL)
}

// TestLoadDataSpecifiedColumns reuse TestLoadDataEscape's test case :-)
func TestLoadDataSpecifiedColumns(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test; drop table if exists load_data_test;")
	tk.MustExec(`create table load_data_test (id int PRIMARY KEY AUTO_INCREMENT, c1 int, c2 varchar(255) default "def", c3 int default 0);`)
	loadSQL := "load data local infile '/tmp/nonexistence.csv' into table load_data_test (c1, c2)"
	ctx := tk.Session().(sessionctx.Context)

	var reader io.ReadCloser = mydump.NewStringReader("7\ta string\n" +
		"8\tstr \\t\n" +
		"9\tstr \\n\n" +
		"10\tboth \\t\\n\n" +
		"11\tstr \\\\\n" +
		"12\t\\r\\t\\n\\0\\Z\\b\n" +
		"\\N\ta string\n")
	var readerBuilder = executor.LoadDataReaderBuilder{
		Build: func(_ string) (
			r io.ReadCloser, err error,
		) {
			return reader, nil
		},
		Wg: &sync.WaitGroup{},
	}
	ctx.SetValue(executor.LoadDataReaderBuilderKey, readerBuilder)
	tk.MustExec(loadSQL)
	require.Equal(t, "Records: 7  Deleted: 0  Skipped: 0  Warnings: 0", tk.Session().LastMessage())
	tk.MustQuery("select * from load_data_test order by id;").Check(testkit.RowsWithSep("|",
		"1|7|a string|0",
		"2|8|str \t|0",
		"3|9|str \n|0",
		"4|10|both \t\n|0",
		"5|11|str \\|0",
		"6|12|"+string([]byte{'\r', '\t', '\n', 0, 26, '\b'})+"|0",
		"7|<nil>|a string|0",
	))
}

func TestLoadDataIgnoreLines(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test; drop table if exists load_data_test;")
	tk.MustExec("CREATE TABLE load_data_test (id INT NOT NULL PRIMARY KEY, value TEXT NOT NULL) CHARACTER SET utf8")
	loadSQL := "load data local infile '/tmp/nonexistence.csv' into table load_data_test ignore 1 lines"
	ctx := tk.Session().(sessionctx.Context)
	tests := []testCase{
		{[]byte("1\tline1\n2\tline2\n"), []string{"2|line2"}, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 0"},
		{[]byte("1\tline1\n2\tline2\n3\tline3\n"), []string{"2|line2", "3|line3"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 0"},
	}
	deleteSQL := "delete from load_data_test"
	selectSQL := "select * from load_data_test;"
	checkCases(tests, loadSQL, t, tk, ctx, selectSQL, deleteSQL)
}

func TestLoadDataNULL(t *testing.T) {
	// https://dev.mysql.com/doc/refman/8.0/en/load-data.html
	// - For the default FIELDS and LINES values, NULL is written as a field value of \N for output, and a field value of \N is read as NULL for input (assuming that the ESCAPED BY character is \).
	// - If FIELDS ENCLOSED BY is not empty, a field containing the literal word NULL as its value is read as a NULL value. This differs from the word NULL enclosed within FIELDS ENCLOSED BY characters, which is read as the string 'NULL'.
	// - If FIELDS ESCAPED BY is empty, NULL is written as the word NULL.
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test; drop table if exists load_data_test;")
	tk.MustExec("CREATE TABLE load_data_test (id VARCHAR(20), value VARCHAR(20)) CHARACTER SET utf8")
	loadSQL := `load data local infile '/tmp/nonexistence.csv' into table load_data_test
FIELDS TERMINATED BY ',' ENCLOSED BY '"' LINES TERMINATED BY '\n';`
	ctx := tk.Session().(sessionctx.Context)
	tests := []testCase{
		{
			[]byte(`NULL,"NULL"
\N,"\N"
"\\N"`),
			[]string{"<nil>|NULL", "<nil>|<nil>", "\\N|<nil>"},
			"Records: 3  Deleted: 0  Skipped: 0  Warnings: 1",
		},
	}
	deleteSQL := "delete from load_data_test"
	selectSQL := "select * from load_data_test;"
	checkCases(tests, loadSQL, t, tk, ctx, selectSQL, deleteSQL)
}

func TestLoadDataReplace(t *testing.T) {
	require.NotNil(t, loadDataStore)
	tk := testkit.NewTestKit(t, loadDataStore)
	tk.MustExec("USE test; DROP TABLE IF EXISTS load_data_replace;")
	tk.MustExec("CREATE TABLE load_data_replace (id INT NOT NULL PRIMARY KEY, value TEXT NOT NULL)")
	tk.MustExec("INSERT INTO load_data_replace VALUES(1,'val 1'),(2,'val 2')")
	loadSQL := "LOAD DATA LOCAL INFILE '/tmp/nonexistence.csv' REPLACE INTO TABLE load_data_replace"
	ctx := tk.Session().(sessionctx.Context)
	tests := []testCase{
		{[]byte("1\tline1\n2\tline2\n"), []string{"1|line1", "2|line2"}, "Records: 2  Deleted: 2  Skipped: 0  Warnings: 0"},
		{[]byte("2\tnew line2\n3\tnew line3\n"), []string{"1|line1", "2|new line2", "3|new line3"}, "Records: 2  Deleted: 1  Skipped: 0  Warnings: 0"},
	}
	deleteSQL := "DO 1"
	selectSQL := "TABLE load_data_replace;"
	checkCases(tests, loadSQL, t, tk, ctx, selectSQL, deleteSQL)
}

// TestLoadDataOverflowBigintUnsigned related to issue 6360
func TestLoadDataOverflowBigintUnsigned(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test; drop table if exists load_data_test;")
	tk.MustExec("CREATE TABLE load_data_test (a bigint unsigned);")
	loadSQL := "load data local infile '/tmp/nonexistence.csv' into table load_data_test"
	ctx := tk.Session().(sessionctx.Context)
	tests := []testCase{
		{[]byte("-1\n-18446744073709551615\n-18446744073709551616\n"), []string{"0", "0", "0"}, "Records: 3  Deleted: 0  Skipped: 0  Warnings: 3"},
		{[]byte("-9223372036854775809\n18446744073709551616\n"), []string{"0", "18446744073709551615"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 2"},
	}
	deleteSQL := "delete from load_data_test"
	selectSQL := "select * from load_data_test;"
	checkCases(tests, loadSQL, t, tk, ctx, selectSQL, deleteSQL)
}

func TestLoadDataWithUppercaseUserVars(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test; drop table if exists load_data_test;")
	tk.MustExec("CREATE TABLE load_data_test (a int, b int);")
	loadSQL := "load data local infile '/tmp/nonexistence.csv' into table load_data_test (@V1)" +
		" set a = @V1, b = @V1*100"
	ctx := tk.Session().(sessionctx.Context)
	tests := []testCase{
		{[]byte("1\n2\n"), []string{"1|100", "2|200"}, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 0"},
	}
	deleteSQL := "delete from load_data_test"
	selectSQL := "select * from load_data_test;"
	checkCases(tests, loadSQL, t, tk, ctx, selectSQL, deleteSQL)
}

func TestLoadDataIntoPartitionedTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table range_t (a int, b int) partition by range (a) ( " +
		"partition p0 values less than (4)," +
		"partition p1 values less than (7)," +
		"partition p2 values less than (11))")
	ctx := tk.Session().(sessionctx.Context)
	loadSQL := "load data local infile '/tmp/nonexistence.csv' into table range_t fields terminated by ','"
	tests := []testCase{
		{[]byte("1,2\n3,4\n5,6\n7,8\n9,10\n"), []string{"1|2", "3|4", "5|6", "7|8", "9|10"}, "Records: 5  Deleted: 0  Skipped: 0  Warnings: 0"},
	}
	deleteSQL := "delete from range_t"
	selectSQL := "select * from range_t order by a;"
	checkCases(tests, loadSQL, t, tk, ctx, selectSQL, deleteSQL)
}

func TestLoadDataFromServerFile(t *testing.T) {
	require.NotNil(t, loadDataStore)
	tk := testkit.NewTestKit(t, loadDataStore)
	tk.MustExec("use test; drop table if exists load_data_test")
	tk.MustExec("create table load_data_test (a int)")
	err := tk.ExecToErr("load data infile 'remote.csv' into table load_data_test")
	require.ErrorContains(t, err, "[executor:8154]Don't support load data from tidb-server's disk.")
}

func TestLoadDataEndpointDomains(t *testing.T) {
	tk := testkit.NewTestKit(t, loadDataStore)
	tk.MustExec("create table test.load_data_endpoints (a int)")
	t.Cleanup(func() { tk.MustExec("drop table test.load_data_endpoints") })
	const source = "s3://bucket/data.csv?secret-access-key=secret-value&endpoint="
	const custom = "https://storage.example.com"
	for _, mode := range []string{"disabled", "v1", "v2"} {
		t.Run(mode, func(t *testing.T) {
			switch mode {
			case "v1":
				semv1.Enable()
				t.Cleanup(semv1.Disable)
			case "v2":
				require.NoError(t, semv2.EnableBy(&semv2.Config{TiDBVersion: "v0.0.0"}))
				t.Cleanup(semv2.Disable)
			}
			// Compile only: accepted sources must not open a storage connection.
			checkSource := func(t *testing.T, path string, local bool, expectedErr error) {
				t.Helper()
				localKeyword := ""
				if local {
					localKeyword = "LOCAL "
				}
				node, err := parser.New().ParseOneStmt("LOAD DATA "+localKeyword+"INFILE '"+path+"' INTO TABLE test.load_data_endpoints", "", "")
				require.NoError(t, err)
				compiler := executor.Compiler{Ctx: tk.Session()}
				stmt, err := compiler.Compile(context.Background(), node)
				if expectedErr != nil {
					require.ErrorIs(t, err, expectedErr)
					require.NotContains(t, err.Error(), "secret-value")
					return
				}
				require.NoError(t, err)
				plan, ok := stmt.Plan.(*plannercore.LoadData)
				require.True(t, ok)
				require.Equal(t, path, plan.Path)
				require.Equal(t, local, plan.FileLocRef == ast.FileLocClient)
			}
			checkSource(t, "gs://bucket/data.csv", false, nil)
			checkSource(t, source, false, nil)
			for _, scheme := range []string{"azure", "azblob"} {
				checkSource(t, scheme+"://bucket/data.csv?account-name=account123&sas-token=secret-value", false, nil)
				checkSource(t, scheme+"://bucket/data.csv?account-name=invalid_name&sas-token=secret-value", false, exeerrors.ErrLoadDataInvalidURI)
				checkSource(t, scheme+"://bucket/data.csv?account-name=invalid_name&sas-token=secret-value", true, nil)
			}
			checkSource(t, source+"https://storage.googleapis.com", false, nil)
			checkSource(t, source+"https://oss-cn-hangzhou.aliyuncs.com", false, nil)
			checkSource(t, source+"https://s3.us-east-1.amazonaws.com", false, exeerrors.ErrLoadDataInvalidURI)
			checkSource(t, "gs://bucket/data.csv?endpoint=https://storage.googleapis.com", false, exeerrors.ErrLoadDataInvalidURI)
			checkSource(t, "oss://bucket/data.csv?endpoint=https://oss-cn-hangzhou.aliyuncs.com", false, exeerrors.ErrLoadDataInvalidURI)
			checkSource(t, source+custom, false, exeerrors.ErrLoadDataInvalidURI)
			checkSource(t, source+custom, true, nil)
			checkSource(t, "/tmp/data%zz.csv?endpoint="+custom, true, nil)
			checkSource(t, "s3://bucket/%zz?secret-access-key=secret-value", false, exeerrors.ErrLoadDataInvalidURI)
			require.ErrorIs(t, tk.ExecToErr("LOAD DATA INFILE 'data.csv' INTO TABLE test.load_data_endpoints"), exeerrors.ErrLoadDataFromServerDisk)
			tk.MustExec("set global tidb_cloud_storage_allowed_endpoints = 'Storage.Example.COM'")
			t.Cleanup(func() { tk.MustExec("set global tidb_cloud_storage_allowed_endpoints = default") })
			checkSource(t, source+custom, false, nil)
			for _, path := range []string{
				source + "https://sub.storage.example.com",
				source + "https://storage.example.org",
				"gs://bucket/data.csv?EndPoint=https://storage.example.org",
				"azblob://bucket/data.csv?%65ndpoint=https://storage.example.org",
				source + "https://storage.googleapis.com&endpoint=https://storage.example.org",
			} {
				checkSource(t, path, false, exeerrors.ErrLoadDataInvalidURI)
			}
			checkSource(t, "s3://bucket/data.csv?region=%zz&secret-access-key=secret-value", false, exeerrors.ErrLoadDataInvalidURI)
			tk.MustExec("set global tidb_cloud_storage_allowed_endpoints = 'storage.example.com, *'")
			checkSource(t, source+"https://storage.example.org", false, nil)
			checkSource(t, source+"https://storage.example.org&endpoint=file://storage.example.com", false, exeerrors.ErrLoadDataInvalidURI)
		})
	}
}

var loadDataStore kv.Storage
var loadDataLowPriorityClient checkKVPrioClient

func prepareLoadDataStore() func() {
	gctuner.GlobalMemoryLimitTuner.Stop()
	store, err := mockstore.NewMockStore(mockstore.WithClientHijacker(func(c tikv.Client) tikv.Client {
		loadDataLowPriorityClient.Client = c
		return &loadDataLowPriorityClient
	}))
	if err != nil {
		panic(err)
	}

	vardef.SetSchemaLease(500 * time.Millisecond)
	session.DisableStats4Test()
	domain.DisablePlanReplayerBackgroundJob4Test()
	dom, err := session.BootstrapSession(store)
	if err != nil {
		_ = store.Close()
		panic(err)
	}
	dom.SetStatsUpdating(true)
	sm := testkit.MockSessionManager{}
	dom.InfoSyncer().SetSessionManager(&sm)
	loadDataStore = store

	return func() {
		loadDataStore = nil
		dom.Close()
		if err := store.Close(); err != nil {
			panic(err)
		}
		resourcemanager.InstanceResourceManager.Reset()
	}
}

func TestFix56408(t *testing.T) {
	require.NotNil(t, loadDataStore)
	tk := testkit.NewTestKit(t, loadDataStore)
	tk.MustExec("USE test; DROP TABLE IF EXISTS a;")
	tk.MustExec("create table a(id int,name varchar(20),addr varchar(100),primary key (id) nonclustered);")
	loadSQL := "LOAD DATA LOCAL INFILE '/tmp/nonexistence.csv' REPLACE INTO TABLE a FIELDS terminated by '|';"
	ctx := tk.Session().(sessionctx.Context)
	tests := []testCase{
		{[]byte("1|aa|beijing\n1|aa|beijing\n1|aa|beijing\n1|aa|beijing\n2|bb|shanghai\n2|bb|shanghai\n2|bb|shanghai\n3|cc|guangzhou\n"),
			[]string{"1 aa beijing", "2 bb shanghai", "3 cc guangzhou"},
			"Records: 8  Deleted: 0  Skipped: 5  Warnings: 0",
		},
	}
	deleteSQL := "DO 1"
	selectSQL := "TABLE a;"
	checkCases(tests, loadSQL, t, tk, ctx, selectSQL, deleteSQL)
	tk.MustExec("ADMIN CHECK TABLE a")
}

// TestLoadDataAutoRandomError tests that LOAD DATA returns proper error
// when inserting explicit values into AUTO_RANDOM column without
// allow_auto_random_explicit_insert enabled.
// See https://github.com/pingcap/tidb/issues/65585
func TestLoadDataAutoRandomError(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_auto_random")
	tk.MustExec("create table t_auto_random (a bigint primary key auto_random(5), b int)")

	// Ensure allow_auto_random_explicit_insert is disabled (default)
	tk.MustExec("set @@allow_auto_random_explicit_insert = false")

	ctx := tk.Session().(sessionctx.Context)

	// Create a reader with explicit value for auto_random column
	var reader io.ReadCloser = mydump.NewStringReader("1,2\n")
	var readerBuilder = executor.LoadDataReaderBuilder{
		Build: func(_ string) (r io.ReadCloser, err error) {
			return reader, nil
		},
		Wg: &sync.WaitGroup{},
	}
	ctx.SetValue(executor.LoadDataReaderBuilderKey, readerBuilder)

	err := tk.ExecToErr("load data local infile '/tmp/test.csv' into table t_auto_random")
	require.ErrorIs(t, err, dbterror.ErrInvalidAutoRandom)
}

func TestLoadDataGeometry(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	ctx := tk.Session().(sessionctx.Context)
	load := func(data, sql string) error {
		var reader io.ReadCloser = mydump.NewStringReader(data)
		ctx.SetValue(executor.LoadDataReaderBuilderKey, executor.LoadDataReaderBuilder{
			Build: func(_ string) (r io.ReadCloser, err error) { return reader, nil },
			Wg:    &sync.WaitGroup{},
		})
		return tk.ExecToErr(sql)
	}
	stored := func(sql string) []string {
		var out []string
		for _, row := range tk.MustQuery(sql).Rows() {
			if row[1] == "<nil>" {
				out = append(out, fmt.Sprintf("%v <nil>", row[0]))
			} else {
				out = append(out, fmt.Sprintf("%v %X", row[0], row[1]))
			}
		}
		return out
	}
	escape := strings.NewReplacer("\\", "\\\\", "\x00", "\\0", "\t", "\\t", "\n", "\\n").Replace

	t.Run("IntoOutfile", func(t *testing.T) {
		tk.MustExec("CREATE TABLE dumped (id INT PRIMARY KEY, g GEOMETRY, p POINT SRID 4326)")
		// MySQL 9.7.2's INTO OUTFILE file: POINT(1 2) at SRID 0 and at 4326, and NULL.
		file := "1\t\\0\\0\\0\\0\x01\x01\\0\\0\\0\\0\\0\\0\\0\\0\\0\xf0?\\0\\0\\0\\0\\0\\0\\0@\t" +
			"\xe6\x10\\0\\0\x01\x01\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0@\\0\\0\\0\\0\\0\\0\xf0?\n" +
			"2\t\\N\t\\N\n"
		require.NoError(t, load(file, "LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' INTO TABLE dumped"))
		require.Equal(t, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 0", tk.Session().LastMessage())
		// A SET clause's value not typed GEOMETRY is a bare value too.
		require.NoError(t, load("3\t000000000101000000000000000000F03F0000000000000040\n",
			"LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' INTO TABLE dumped (id, @h) SET g = UNHEX(@h)"))
		require.Equal(t, []string{
			"1 01000000000101000000000000000000F03F0000000000000040",
			"2 <nil>",
			"3 01000000000101000000000000000000F03F0000000000000040",
		}, stored("SELECT id, g FROM dumped ORDER BY id"))
		require.Equal(t, []string{"1 01E610000001010000000000000000000040000000000000F03F"}, stored("SELECT id, p FROM dumped WHERE p IS NOT NULL"))
	})

	t.Run("Errors", func(t *testing.T) {
		// Errors whatever the SQL mode and IGNORE, as in MySQL 9.7.2.
		tk.MustExec("CREATE TABLE errs (id INT PRIMARY KEY, g GEOMETRY, p POINT SRID 4326)")
		bad := "4\t\\0\x01\t\\N\n"
		wrongSRID := "4\t\\N\t\\0\\0\\0\\0\x01\x01\\0\\0\\0\\0\\0\\0\\0\\0\\0\xf0?\\0\\0\\0\\0\\0\\0\\0@\n"
		for _, sql := range []string{
			"LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' INTO TABLE errs",
			"LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' IGNORE INTO TABLE errs",
		} {
			for _, sqlMode := range []string{"DEFAULT", "''"} {
				tk.MustExec("SET sql_mode = " + sqlMode)
				err := load(bad, sql)
				require.True(t, types.ErrCantCreateGeometryObject.Equal(err), "%s: %v", sql, err)
				err = load(wrongSRID, sql)
				require.True(t, types.ErrWrongSRIDForColumn.Equal(err), "%s: %v", sql, err)
			}
		}
		tk.MustExec("SET sql_mode = DEFAULT")
		tk.MustQuery("SELECT COUNT(*) FROM errs").Check(testkit.Rows("0"))
	})

	t.Run("BareAndStored", func(t *testing.T) {
		// A bare value with a Z coordinate is taken; a stored value is not a bare value.
		tk.MustExec("CREATE TABLE z (id INT PRIMARY KEY, g GEOMETRY, p POINT SRID 4326)")
		pointZ := "\x00\x00\x00\x00\x01\x01\x00\x00\x80\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\x00\x40\x00\x00\x00\x00\x00\x00\x08\x40"
		require.NoError(t, load("5\t"+escape(pointZ)+"\n", "LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' INTO TABLE z"))
		require.NoError(t, load("6\t000000000101000080000000000000F03F00000000000000400000000000000840\n",
			"LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' INTO TABLE z (id, @h) SET g = UNHEX(@h)"))
		require.Equal(t, []string{
			"5 01000000000101000080000000000000F03F00000000000000400000000000000840",
			"6 01000000000101000080000000000000F03F00000000000000400000000000000840",
		}, stored("SELECT id, g FROM z ORDER BY id"))
		stored0 := "\x01\x00\x00\x00\x00\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\x00\x40"
		for _, line := range []string{
			stored0,
			// A linestring of one point.
			"\x00\x00\x00\x00\x01\x02\x00\x00\x00\x01\x00\x00\x00" + strings.Repeat("\x00", 16),
		} {
			err := load("7\t"+escape(line)+"\t\\N\n", "LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' INTO TABLE z")
			require.True(t, types.ErrCantCreateGeometryObject.Equal(err), "%v", err)
		}
		tk.MustQuery("SELECT COUNT(*) FROM z").Check(testkit.Rows("2"))
	})

	t.Run("NotNull", func(t *testing.T) {
		// NULL, given or missing, for a NOT NULL geometry column: 1263 even under IGNORE (MySQL 9.7.2).
		tk.MustExec("CREATE TABLE nn (id INT PRIMARY KEY, g GEOMETRY NOT NULL)")
		for _, data := range []string{"1\t\\N\n", "1\n"} {
			for _, sql := range []string{
				"LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' INTO TABLE nn",
				"LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' IGNORE INTO TABLE nn",
			} {
				err := load(data, sql)
				require.ErrorContains(t, err, "[executor:1263]Column set to default value; NULL supplied to NOT NULL column 'g'", "%q, %s", data, sql)
			}
		}
		// A column the statement does not list: error 1364, as in MySQL.
		for _, sql := range []string{
			"LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' INTO TABLE nn (id)",
			"LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' IGNORE INTO TABLE nn (id)",
		} {
			err := load("1\n", sql)
			require.ErrorContains(t, err, "[table:1364]Field 'g' doesn't have a default value", sql)
		}
		tk.MustQuery("SELECT COUNT(*) FROM nn").Check(testkit.Rows("0"))
	})

	t.Run("OtherNotNull", func(t *testing.T) {
		// Other NOT NULL columns keep warning 1364 and their zero value.
		tk.MustExec("CREATE TABLE nz (id INT PRIMARY KEY, n INT NOT NULL, v VARCHAR(10) NOT NULL)")
		tk.MustExec("CREATE TABLE nzg (id INT PRIMARY KEY, n INT NOT NULL, v VARCHAR(10) NOT NULL, g GEOMETRY NOT NULL)")
		const point0Hex = "000000000101000000000000000000F03F0000000000000040" // POINT(1 2)
		for _, c := range []struct{ data, sql, table string }{
			{"1\n", "LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' INTO TABLE nz (id)", "nz"},
			{"1\n", "LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' IGNORE INTO TABLE nz (id)", "nz"},
			{"1\t" + point0Hex + "\n", "LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' INTO TABLE nzg (id, @h) SET g = UNHEX(@h)", "nzg"},
			{"1\t" + point0Hex + "\n", "LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' IGNORE INTO TABLE nzg (id, @h) SET g = UNHEX(@h)", "nzg"},
		} {
			tk.MustExec("DELETE FROM nz")
			tk.MustExec("DELETE FROM nzg")
			require.NoError(t, load(c.data, c.sql))
			require.Equal(t, "Records: 1  Deleted: 0  Skipped: 0  Warnings: 2", tk.Session().LastMessage(), c.sql)
			tk.MustQuery("SHOW WARNINGS").Check(testkit.Rows(
				"Warning 1364 Field 'n' doesn't have a default value",
				"Warning 1364 Field 'v' doesn't have a default value"))
			tk.MustQuery("SELECT id, n, v FROM " + c.table).Check(testkit.Rows("1 0 "))
			if c.table == "nzg" {
				require.Equal(t, []string{"1 01" + point0Hex}, stored("SELECT id, g FROM nzg"), c.sql)
			}
		}
	})

	t.Run("AutoIncrement", func(t *testing.T) {
		// An AUTO_INCREMENT column without a default keeps warning 1364 and skips the row.
		tk.MustExec("CREATE TABLE ai (a INT AUTO_INCREMENT, b INT, g GEOMETRY, KEY (a))")
		tk.MustExec("ALTER TABLE ai ALTER COLUMN a DROP DEFAULT")
		for _, sql := range []string{
			"LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' INTO TABLE ai (b)",
			"LOAD DATA LOCAL INFILE '/tmp/nonexistence.tsv' IGNORE INTO TABLE ai (b)",
		} {
			require.NoError(t, load("1\n", sql))
			tk.MustQuery("SHOW WARNINGS").Check(testkit.Rows("Warning 1364 Field 'a' doesn't have a default value"))
		}
		tk.MustQuery("SELECT COUNT(*) FROM ai").Check(testkit.Rows("0"))
	})
}

type checkKVPrioClient struct {
	tikv.Client

	want    kvrpcpb.CommandPri
	enabled int32
}

func (c *checkKVPrioClient) enable(want kvrpcpb.CommandPri) {
	c.want = want
	atomic.StoreInt32(&c.enabled, 1)
}

func (c *checkKVPrioClient) disable() {
	atomic.StoreInt32(&c.enabled, 0)
}

func (c *checkKVPrioClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if ctx.Value(c) != nil && atomic.LoadInt32(&c.enabled) == 1 {
		// LOAD DATA uses KV reads for conflict checks and KV writes (2PC) for inserting rows.
		// Only check request types that are expected to be part of that path, to reduce noise.
		switch req.Type {
		case tikvrpc.CmdBatchGet, tikvrpc.CmdGet, tikvrpc.CmdScan,
			tikvrpc.CmdPrewrite, tikvrpc.CmdCommit, tikvrpc.CmdCleanup, tikvrpc.CmdBatchRollback:
			if req.Priority != c.want {
				return nil, errors.New("unexpected kv request priority")
			}
		}
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

func TestLoadDataLowPrioritySetsKVLowPriority(t *testing.T) {
	require.NotNil(t, loadDataStore)
	cli := &loadDataLowPriorityClient

	// Use a context marker so the priority checker only applies to requests issued by this test execution.
	ctx := context.WithValue(context.Background(), cli, 42)

	tk := testkit.NewTestKit(t, loadDataStore)
	sctx := tk.Session().(sessionctx.Context)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists load_data_low_prio")
	// Use explicit primary key values so LOAD DATA doesn't need to allocate _tidb_rowid (autoid/meta txn),
	// which would generate high-priority internal KV requests.
	tk.MustExec("create table load_data_low_prio (a int primary key, b int unique)")

	var reader io.ReadCloser = mydump.NewStringReader("1\t10\n")
	var readerBuilder = executor.LoadDataReaderBuilder{
		Build: func(_ string) (
			r io.ReadCloser, err error,
		) {
			return reader, nil
		},
		Wg: &sync.WaitGroup{},
	}
	sctx.SetValue(executor.LoadDataReaderBuilderKey, readerBuilder)

	cli.enable(kvrpcpb.CommandPri_Low)
	tk.MustExecWithContext(ctx, "load data low_priority local infile '/tmp/nonexistence.csv' into table load_data_low_prio")
	cli.disable()

	tk.MustQuery("select * from load_data_low_prio").Check(testkit.Rows("1 10"))
	require.NoError(t, reader.Close())
}
