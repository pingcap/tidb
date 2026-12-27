// Copyright 2020 PingCAP, Inc.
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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func cmpAndRm(expected, outfile string, t *testing.T) {
	content, err := os.ReadFile(outfile)
	require.NoError(t, err)
	require.Equal(t, expected, string(content))
	require.NoError(t, os.Remove(outfile))
}

func randomSelectFilePath(testName string) string {
	return filepath.Join(os.TempDir(), fmt.Sprintf("select-into-%v-%v.data", testName, time.Now().Nanosecond()))
}

func TestSelectIntoFileExists(t *testing.T) {
	outfile := randomSelectFilePath("TestSelectIntoFileExists")
	defer func() {
		require.NoError(t, os.Remove(outfile))
	}()
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	sql := fmt.Sprintf("select 1 into outfile %q", outfile)
	tk.MustExec(sql)
	err := tk.ExecToErr(sql)
	require.Error(t, err)
	require.Truef(t, strings.Contains(err.Error(), "already exists") || strings.Contains(err.Error(), "file exists"), "err: %v", err)
	require.True(t, strings.Contains(err.Error(), outfile))
}

func TestSelectIntoOutfilePointGet(t *testing.T) {
	outfile := randomSelectFilePath("TestSelectIntoOutfilePointGet")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec(`create table t (id int not null, primary key (id) /*T![clustered_index] CLUSTERED */ );`)
	tk.MustExec(`insert into t values(1);`)
	tk.MustExec(fmt.Sprintf("select * from t where id = 1 into outfile %q", outfile))
	cmpAndRm("1\n", outfile, t)
}

func TestSelectIntoOutfileTypes(t *testing.T) {
	outfile := randomSelectFilePath("TestSelectIntoOutfileTypes")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE `t` ( `a` bit(10) DEFAULT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;")
	tk.MustExec("INSERT INTO `t` VALUES (_binary '\\0'), (_binary '\\1'), (_binary '\\2'), (_binary '\\3');")
	tk.MustExec(fmt.Sprintf("SELECT * FROM t INTO OUTFILE %q", outfile))
	cmpAndRm("\\0\\0\n\\01\n\\02\n\\03\n", outfile, t)

	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE `t` (col ENUM ('value1','value2','value3'));")
	tk.MustExec("INSERT INTO t values ('value1'), ('value2');")
	tk.MustExec(fmt.Sprintf("SELECT * FROM t INTO OUTFILE %q", outfile))
	cmpAndRm("value1\nvalue2\n", outfile, t)

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t ( v json);")
	tk.MustExec(`insert into t values ('{"id": 1, "name": "aaa"}'), ('{"id": 2, "name": "xxx"}');`)
	tk.MustExec(fmt.Sprintf("SELECT * FROM t INTO OUTFILE %q", outfile))
	cmpAndRm(`{"id": 1, "name": "aaa"}
{"id": 2, "name": "xxx"}
`, outfile, t)

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (v tinyint unsigned)")
	tk.MustExec("insert into t values (0), (1)")
	tk.MustExec(fmt.Sprintf("SELECT * FROM t INTO OUTFILE %q", outfile))
	cmpAndRm(`0
1
`, outfile, t)

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (id float(16,2)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	tk.MustExec("insert into t values (3.4), (1), (10.1), (2.00)")
	tk.MustExec(fmt.Sprintf("SELECT * FROM t ORDER BY id INTO OUTFILE %q", outfile))
	cmpAndRm(`1.00
2.00
3.40
10.10
`, outfile, t)
}

func TestSelectIntoOutfileGeometry(t *testing.T) {
	outfile := randomSelectFilePath("TestSelectIntoOutfileGeometry")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (id INT PRIMARY KEY, g GEOMETRY, p POINT SRID 4326)")
	tk.MustExec("INSERT INTO t VALUES " +
		"(1, 0x000000000101000000000000000000F03F0000000000000040, 0xE610000001010000000000000000000040000000000000F03F), " +
		"(2, NULL, NULL), (3, 0x00000000010700000000000000, NULL), " +
		"(4, 0x0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F, NULL)")
	// A geometry is written as its bare value, escaped as a binary string: the files are
	// byte for byte what MySQL 9.7.2 writes for the same rows.
	tk.MustExec(fmt.Sprintf("SELECT id, g, p FROM t ORDER BY id INTO OUTFILE %q", outfile))
	cmpAndRm("1\t\\0\\0\\0\\0\x01\x01\\0\\0\\0\\0\\0\\0\\0\\0\\0\xf0?\\0\\0\\0\\0\\0\\0\\0@\t"+
		"\xe6\x10\\0\\0\x01\x01\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0@\\0\\0\\0\\0\\0\\0\xf0?\n"+
		"2\t\\N\t\\N\n"+
		"3\t\\0\\0\\0\\0\x01\x07\\0\\0\\0\\0\\0\\0\\0\t\\N\n"+
		"4\t\\0\\0\\0\\0\x01\x02\\0\\0\\0\x02\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0"+
		"\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0\xf0?\\0\\0\\0\\0\\0\\0\xf0?\t\\N\n", outfile, t)
	tk.MustExec(fmt.Sprintf("SELECT g, p FROM t ORDER BY id INTO OUTFILE %q FIELDS TERMINATED BY ',' ENCLOSED BY '\"'", outfile))
	cmpAndRm("\"\\0\\0\\0\\0\x01\x01\\0\\0\\0\\0\\0\\0\\0\\0\\0\xf0?\\0\\0\\0\\0\\0\\0\\0@\","+
		"\"\xe6\x10\\0\\0\x01\x01\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0@\\0\\0\\0\\0\\0\\0\xf0?\"\n"+
		"\\N,\\N\n"+
		"\"\\0\\0\\0\\0\x01\x07\\0\\0\\0\\0\\0\\0\\0\",\\N\n"+
		"\"\\0\\0\\0\\0\x01\x02\\0\\0\\0\x02\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0"+
		"\\0\\0\\0\\0\\0\\0\\0\\0\\0\\0\xf0?\\0\\0\\0\\0\\0\\0\xf0?\",\\N\n", outfile, t)

	// POINT Z (1 2 3), which MySQL cannot hold, is written as its bare value too.
	tk.MustExec("INSERT INTO t (id, g) VALUES (5, 0x000000000101000080000000000000F03F00000000000000400000000000000840)")
	tk.MustExec(fmt.Sprintf("SELECT g FROM t WHERE id = 5 INTO OUTFILE %q", outfile))
	cmpAndRm("\\0\\0\\0\\0\x01\x01\\0\\0\x80\\0\\0\\0\\0\\0\\0\xf0?\\0\\0\\0\\0\\0\\0\\0@\\0\\0\\0\\0\\0\\0\x08@\n", outfile, t)
}

func TestSelectIntoOutfileVector(t *testing.T) {
	enclosedFile := randomSelectFilePath("TestSelectIntoOutfileVectorEnclosed")
	escapedFile := randomSelectFilePath("TestSelectIntoOutfileVectorEscaped")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table v (id int, emb vector(3))")
	tk.MustExec("insert into v values (1, '[1,2,3]'), (2, '[0.5,-1,2]')")

	tk.MustExec(fmt.Sprintf(`SELECT * FROM v ORDER BY id INTO OUTFILE %q FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'`, enclosedFile))
	cmpAndRm("1,\"[1,2,3]\"\n2,\"[0.5,-1,2]\"\n", enclosedFile, t)

	tk.MustExec(fmt.Sprintf(`SELECT * FROM v ORDER BY id INTO OUTFILE %q FIELDS TERMINATED BY ',' ESCAPED BY '#'`, escapedFile))
	cmpAndRm("1,[1#,2#,3]\n2,[0.5#,-1#,2]\n", escapedFile, t)
}

func TestSelectIntoOutfileBitEscaping(t *testing.T) {
	outfile := randomSelectFilePath("TestSelectIntoOutfileBitEscaping")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table b (id int primary key, flags bit(8))")
	tk.MustExec("insert into b values (1, b'00001010'), (2, b'01011100'), (3, b'00001001'), (4, b'00000001')")
	expected := "1\t\\\n\n2\t\\\\\n3\t\\\t\n4\t\x01\n"
	tk.MustExec(fmt.Sprintf("SELECT * FROM b ORDER BY id INTO OUTFILE %q", outfile))
	cmpAndRm(expected, outfile, t)

	optionallyEnclosedFile := randomSelectFilePath("TestSelectIntoOutfileBitEscapingOptionallyEnclosed")
	tk.MustExec(fmt.Sprintf(`SELECT * FROM b ORDER BY id INTO OUTFILE %q FIELDS OPTIONALLY ENCLOSED BY '"'`, optionallyEnclosedFile))
	cmpAndRm(expected, optionallyEnclosedFile, t)
}

func TestSelectIntoOutfileFromTable(t *testing.T) {
	outfile := randomSelectFilePath("TestSelectIntoOutfileFromTable")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (i int, r real, d decimal(10, 5), s varchar(100), dt datetime, ts timestamp, du time, j json)")
	tk.MustExec("insert into t values (1, 1.1, 0.1, 'a', '2000-01-01', '01:01:01', '01:01:01', '[1]')")
	tk.MustExec("insert into t values (2, 2.2, 0.2, 'b', '2000-02-02', '02:02:02', '02:02:02', '[1,2]')")
	tk.MustExec("insert into t values (null, null, null, null, '2000-03-03', '03:03:03', '03:03:03', '[1,2,3]')")
	tk.MustExec("insert into t values (4, 4.4, 0.4, 'd', null, null, null, null)")

	tk.MustExec(fmt.Sprintf("select * from t into outfile %q", outfile))
	cmpAndRm(`1	1.1	0.10000	a	2000-01-01 00:00:00	2001-01-01 00:00:00	01:01:01	[1]
2	2.2	0.20000	b	2000-02-02 00:00:00	2002-02-02 00:00:00	02:02:02	[1, 2]
\N	\N	\N	\N	2000-03-03 00:00:00	2003-03-03 00:00:00	03:03:03	[1, 2, 3]
4	4.4	0.40000	d	\N	\N	\N	\N
`, outfile, t)
	require.Equal(t, uint64(4), tk.Session().GetSessionVars().StmtCtx.AffectedRows())

	tk.MustExec(fmt.Sprintf("select * from t into outfile %q fields terminated by ',' enclosed by '\"' escaped by '#'", outfile))
	cmpAndRm(`"1","1.1","0.10000","a","2000-01-01 00:00:00","2001-01-01 00:00:00","01:01:01","[1]"
"2","2.2","0.20000","b","2000-02-02 00:00:00","2002-02-02 00:00:00","02:02:02","[1, 2]"
#N,#N,#N,#N,"2000-03-03 00:00:00","2003-03-03 00:00:00","03:03:03","[1, 2, 3]"
"4","4.4","0.40000","d",#N,#N,#N,#N
`, outfile, t)
	require.Equal(t, uint64(4), tk.Session().GetSessionVars().StmtCtx.AffectedRows())

	tk.MustExec(fmt.Sprintf("select * from t into outfile %q fields terminated by ',' optionally enclosed by '\"' escaped by '#'", outfile))
	cmpAndRm(`1,1.1,0.10000,"a","2000-01-01 00:00:00","2001-01-01 00:00:00","01:01:01","[1]"
2,2.2,0.20000,"b","2000-02-02 00:00:00","2002-02-02 00:00:00","02:02:02","[1, 2]"
#N,#N,#N,#N,"2000-03-03 00:00:00","2003-03-03 00:00:00","03:03:03","[1, 2, 3]"
4,4.4,0.40000,"d",#N,#N,#N,#N
`, outfile, t)
	require.Equal(t, uint64(4), tk.Session().GetSessionVars().StmtCtx.AffectedRows())

	tk.MustExec(fmt.Sprintf("select * from t into outfile %q fields terminated by ',' optionally enclosed by '\"' escaped by '#' lines terminated by '<<<\n'", outfile))
	cmpAndRm(`1,1.1,0.10000,"a","2000-01-01 00:00:00","2001-01-01 00:00:00","01:01:01","[1]"<<<
2,2.2,0.20000,"b","2000-02-02 00:00:00","2002-02-02 00:00:00","02:02:02","[1, 2]"<<<
#N,#N,#N,#N,"2000-03-03 00:00:00","2003-03-03 00:00:00","03:03:03","[1, 2, 3]"<<<
4,4.4,0.40000,"d",#N,#N,#N,#N<<<
`, outfile, t)
	require.Equal(t, uint64(4), tk.Session().GetSessionVars().StmtCtx.AffectedRows())
}

func TestSelectIntoOutfileLinesStartingBy(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, v varchar(20))")
	tk.MustExec("insert into t values (1, 'x'), (2, 'y'), (3, null)")
	tk.MustExec("set tidb_init_chunk_size = 1")
	for _, tt := range []struct {
		name     string
		query    string
		options  string
		expected string
	}{
		{"default", "select * from t order by id", `fields terminated by ','`, "1,x\n2,y\n3,\\N\n"},
		{"empty prefix", "select * from t order by id", `fields terminated by ',' lines starting by ''`, "1,x\n2,y\n3,\\N\n"},
		{"multiple rows", "select * from t order by id", `fields terminated by ',' lines starting by 'PREFIX'`, "PREFIX1,x\nPREFIX2,y\nPREFIX3,\\N\n"},
		{"literal prefix", "select * from t order by id", `fields terminated by ',' enclosed by '"' escaped by '#' lines starting by '#,"' terminated by 'END'`, "#,\"\"1\",\"x\"END#,\"\"2\",\"y\"END#,\"\"3\",#NEND"},
		{"null first field", "select v, id from t where id = 3", `fields terminated by ',' lines starting by 'PREFIX'`, "PREFIX\\N,3\n"},
		{"empty result", "select * from t where id < 0", `lines starting by 'PREFIX'`, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			outfile := filepath.Join(t.TempDir(), "out.txt")
			tk.MustExec(fmt.Sprintf("%s into outfile %q %s", tt.query, outfile, tt.options))
			cmpAndRm(tt.expected, outfile, t)
		})
	}
}

func TestSelectIntoOutfileConstant(t *testing.T) {
	outfile := randomSelectFilePath("TestSelectIntoOutfileConstant")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// On windows the outfile name looks like "C:\Users\genius\AppData\Local\Temp\select-into-outfile.data",
	// fmt.Sprintf("%q") is used otherwise the string become
	// "C:UsersgeniusAppDataLocalTempselect-into-outfile.data".
	tk.MustExec(fmt.Sprintf("select 1, 2, 3, '4', '5', '6', 7.7, 8.8, 9.9, null into outfile %q", outfile)) // test constants
	cmpAndRm(`1	2	3	4	5	6	7.7	8.8	9.9	\N
`, outfile, t)

	tk.MustExec(fmt.Sprintf("select 1e10, 1e20, 1.234567e8, 0.000123e3, 1.01234567890123456789, 123456789e-10 into outfile %q", outfile))
	cmpAndRm(`10000000000	1e20	123456700	0.123	1.01234567890123456789	0.0123456789
`, outfile, t)
}

func TestDeliminators(t *testing.T) {
	outfile := randomSelectFilePath("TestDeliminators")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("CREATE TABLE `tx` (`a` varbinary(20) DEFAULT NULL,`b` int DEFAULT NULL)")
	err := tk.ExecToErr(fmt.Sprintf("select * from `tx` into outfile %q fields enclosed by '\"\"'", outfile))
	// enclosed by must be a single character
	require.Error(t, err)
	require.Truef(t, strings.Contains(err.Error(), "Field separator argument is not what is expected"), "err: %v", err)
	err = tk.ExecToErr(fmt.Sprintf("select * from `tx` into outfile %q fields escaped by 'gg'", outfile))
	// so does escaped by
	require.Error(t, err)
	require.Truef(t, strings.Contains(err.Error(), "Field separator argument is not what is expected"), "err: %v", err)

	// since the above two test cases failed, it should not has outfile remained on disk
	_, err = os.Stat(outfile)
	require.Truef(t, os.IsNotExist(err), "err: %v", err)

	tk.MustExec("insert into tx values (NULL, NULL);\n")
	tk.MustExec(fmt.Sprintf("select * from `tx` into outfile %q fields escaped by ''", outfile))
	// if escaped by is set as empty, then NULL should not be escaped
	cmpAndRm("NULL\tNULL\n", outfile, t)

	tk.MustExec("delete from tx")
	tk.MustExec("insert into tx values ('d\",\"e\",', 3), ('\\\\', 2)")
	tk.MustExec(fmt.Sprintf("select * from `tx` into outfile %q FIELDS TERMINATED BY ',' ENCLOSED BY '\"' LINES TERMINATED BY '\\n'", outfile))
	// enclosed by character & escaped by characters should be escaped, no matter what
	cmpAndRm("\"d\\\",\\\"e\\\",\",\"3\"\n\"\\\\\",\"2\"\n", outfile, t)

	tk.MustExec("delete from tx")
	tk.MustExec("insert into tx values ('a\tb', 1)")
	tk.MustExec(fmt.Sprintf("select * from `tx` into outfile %q FIELDS TERMINATED BY ',' ENCLOSED BY '\"' escaped by '\t' LINES TERMINATED BY '\\n'", outfile))
	// enclosed by character & escaped by characters should be escaped, no matter what
	cmpAndRm("\"a\t\tb\",\"1\"\n", outfile, t)

	tk.MustExec("delete from tx")
	tk.MustExec(`insert into tx values ('d","e",', 1)`)
	tk.MustExec(`insert into tx values (unhex("00"), 2)`)
	tk.MustExec(`insert into tx values ("\r\n\b\Z\t", 3)`)
	tk.MustExec(`insert into tx values (null, 4)`)
	tk.MustExec(fmt.Sprintf("select * from `tx` into outfile %q FIELDS TERMINATED BY ',' ENCLOSED BY '\"' LINES TERMINATED BY '\\n'", outfile))
	// line terminator will be escaped
	cmpAndRm("\"d\\\",\\\"e\\\",\",\"1\"\n"+"\"\\0\",\"2\"\n"+"\"\r\\\n\b\032\t\",\"3\"\n"+"\\N,\"4\"\n", outfile, t)

	tk.MustExec("create table tb (s char(10), b bit(48), bb blob(6))")
	tk.MustExec("insert into tb values ('\\0\\b\\n\\r\\t\\Z', _binary '\\0\\b\\n\\r\\t\\Z', unhex('00080A0D091A'))")
	tk.MustExec(fmt.Sprintf("select * from tb into outfile %q", outfile))
	// BIT values use the same escaping as other byte fields.
	cmpAndRm("\\0\b\\\n\r\\\t\032\t"+"\\0\b\\\n\r\\\t\032\t"+"\\0\b\\\n\r\\\t\032\n", outfile, t)

	tk.MustExec("create table zero (a varchar(10), b varchar(10), c varchar(10))")
	tk.MustExec("insert into zero values (unhex('00'), _binary '\\0', '\\0')")
	tk.MustExec(fmt.Sprintf("select * from zero into outfile %q", outfile))
	// zero will always be escaped
	cmpAndRm("\\0\t\\0\t\\0\n", outfile, t)
	tk.MustExec(fmt.Sprintf("select * from zero into outfile %q fields enclosed by '\"'", outfile))
	// zero will always be escaped, including when being enclosed
	cmpAndRm("\"\\0\"\t\"\\0\"\t\"\\0\"\n", outfile, t)

	tk.MustExec("create table tt (a char(10), b char(10), c char(10))")
	tk.MustExec("insert into tt values ('abcd', 'abcd', 'abcd')")
	tk.MustExec(fmt.Sprintf("select * from tt into outfile %q fields terminated by 'a-' lines terminated by 'b--'", outfile))
	// when not escaped, the first character of both terminators will be escaped
	cmpAndRm("\\a\\bcda-\\a\\bcda-\\a\\bcdb--", outfile, t)
	tk.MustExec(fmt.Sprintf("select * from tt into outfile %q fields terminated by 'a-' enclosed by '\"' lines terminated by 'b--'", outfile))
	// when escaped, only line terminator's first character will be escaped
	cmpAndRm("\"a\\bcd\"a-\"a\\bcd\"a-\"a\\bcd\"b--", outfile, t)
}

func TestDumpReal(t *testing.T) {
	cases := []struct {
		val    float64
		dec    int
		result string
	}{
		{1.2, 1, "1.2"},
		{1.2, 2, "1.20"},
		{2, 2, "2.00"},
		{2.333, types.UnspecifiedLength, "2.333"},
		{1e14, types.UnspecifiedLength, "100000000000000"},
		{1e15, types.UnspecifiedLength, "1e15"},
		{1e-15, types.UnspecifiedLength, "0.000000000000001"},
		{1e-16, types.UnspecifiedLength, "1e-16"},
	}
	for _, testCase := range cases {
		tp := types.NewFieldType(mysql.TypeDouble)
		tp.SetDecimal(testCase.dec)
		_, buf := executor.DumpRealOutfile(nil, nil, testCase.val, tp)
		require.Equal(t, testCase.result, string(buf))
	}
}

func TestEscapeType(t *testing.T) {
	outfile := randomSelectFilePath("TestEscapeType")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec(`create table t (
	a int,
	b double,
	c varchar(10),
	d blob,
	e json,
	f set('1', '2', '3'),
	g enum('1', '2', '3'))`)
	tk.MustExec(`insert into t values (1, 1, "1", "1", '{"key": 1}', "1", "1")`)

	tk.MustExec(fmt.Sprintf("select * from t into outfile '%v' fields terminated by ',' escaped by '1'", outfile))
	cmpAndRm(`1,1,11,11,{"key": 11},11,11
`, outfile, t)
}

func TestYearType(t *testing.T) {
	outfile := randomSelectFilePath("TestYearType")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(time1 year(4) default '2030');")
	tk.MustExec("insert into t values (2010), (2011), (2012);")
	tk.MustExec("insert into t values ();")

	tk.MustExec(fmt.Sprintf("select * from t into outfile '%v' fields terminated by ',' optionally enclosed by '\"' lines terminated by '\\n';", outfile))
	cmpAndRm("2010\n2011\n2012\n2030\n", outfile, t)
}
