// Copyright 2015 PingCAP, Inc.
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

package core_test

import (
	"context"
	"strings"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/util/coretestsdk"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/stretchr/testify/require"
)

func runSQL(t *testing.T, ctx sessionctx.Context, is infoschema.InfoSchema, sql string, inPrepare bool, terr error) {
	stmts, err := session.Parse(ctx, sql)
	require.NoErrorf(t, err, "sql: %s", sql)
	require.Len(t, stmts, 1)
	stmt := stmts[0]
	var opts []core.PreprocessOpt
	if inPrepare {
		opts = append(opts, core.InPrepare)
	}
	nodeW := resolve.NewNodeW(stmt)
	err = core.Preprocess(context.Background(), ctx, nodeW, append(opts, core.WithPreprocessorReturn(&core.PreprocessorReturn{InfoSchema: is}))...)
	require.Truef(t, terror.ErrorEqual(err, terr), "sql: %s, err:%v, terr:%v", sql, err, terr)
}

func TestPreprocessMViewShadowResolution(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.Session().GetSessionVars().User = &auth.UserIdentity{AuthUsername: "u", AuthHostname: "%"}

	shadow := &model.TableInfo{
		ID:                     1,
		Name:                   ast.NewCIStr("mv_shadow"),
		State:                  model.StatePublic,
		MaterializedViewShadow: &model.MaterializedViewShadowInfo{SourceMViewID: 2},
	}
	is := infoschema.MockInfoSchema([]*model.TableInfo{shadow})
	stmts, err := session.Parse(tk.Session(), "select * from mv_shadow")
	require.NoError(t, err)
	require.Len(t, stmts, 1)

	err = core.Preprocess(
		context.Background(),
		tk.Session(),
		resolve.NewNodeW(stmts[0]),
		core.WithPreprocessorReturn(&core.PreprocessorReturn{InfoSchema: is}),
	)
	require.NoError(t, err)
}

func TestPreprocessRefreshMaterializedViewTargetResolution(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tests := []struct {
		sql       string
		expectErr bool
	}{
		{"refresh materialized view mv complete out of place", false},
		{"refresh materialized view mv complete in place", true},
		{"refresh materialized view mv complete delta apply", true},
		{"refresh materialized view mv fast", true},
	}
	for _, tt := range tests {
		stmts, err := session.Parse(tk.Session(), tt.sql)
		require.NoError(t, err, tt.sql)
		require.Len(t, stmts, 1, tt.sql)

		err = core.Preprocess(
			context.Background(),
			tk.Session(),
			resolve.NewNodeW(stmts[0]),
			core.WithPreprocessorReturn(&core.PreprocessorReturn{InfoSchema: infoschema.MockInfoSchema(nil)}),
		)
		if tt.expectErr {
			require.ErrorContains(t, err, "Table 'test.mv' doesn't exist", tt.sql)
		} else {
			require.NoError(t, err, tt.sql)
		}
	}
}

func TestValidator(t *testing.T) {
	t.Run("SelectLockModes", testSelectLockModes)

	tests := []struct {
		sql       string
		inPrepare bool
		err       error
	}{
		{"select ?", false, parser.ErrSyntax},
		{"select ?", true, nil},
		// TABLE and VALUES use SelectStmt without SelectStmtOpts.
		{"table t", false, nil},
		{"values row(1)", false, nil},
		{"explain table t", false, nil},
		// Keep error precedence and skipped binding subtrees covered here.
		{"create table new_t as select SQL_CALC_FOUND_ROWS 1", false,
			errors.New("'CREATE TABLE ... SELECT' is not implemented yet")},
		{"insert into missing_t select SQL_CALC_FOUND_ROWS 1", false,
			infoschema.ErrTableNotExists.GenWithStackByArgs("test", "missing_t")},
		{"select * from missing_t where (select SQL_CALC_FOUND_ROWS 1)", false,
			infoschema.ErrTableNotExists.GenWithStackByArgs("test", "missing_t")},
		{"select SQL_CALC_FOUND_ROWS * from missing_t where (select SQL_CALC_FOUND_ROWS 1)", false,
			plannererrors.ErrCantUseOptionHere.GenWithStackByArgs("SQL_CALC_FOUND_ROWS")},
		{"select SQL_CALC_FOUND_ROWS * from t for update of missing_t", false,
			plannererrors.ErrUnknownTable.GenWithStackByArgs("missing_t", "locking clause")},
		{"create global binding for select SQL_CALC_FOUND_ROWS a from t using select SQL_CALC_FOUND_ROWS a from t", false, nil},
		{"drop global binding for select SQL_CALC_FOUND_ROWS a from t", false, nil},
		{"create table t(id int not null auto_increment default 2, key (id))", true,
			errors.New("[types:1067]Invalid default value for 'id'")},
		{"create table t(id int not null default 2 auto_increment, key (id))", true,
			errors.New("Invalid default value for 'id'")},
		// Default value can be null when the column is primary key in MySQL 5.6.
		// But it can't be null in MySQL 5.7.
		{"create table t(id int auto_increment default null, primary key (id))", true, nil},
		{"create table t(id int default null auto_increment, primary key (id))", true, nil},
		{"create table t(id int not null auto_increment)", true, nil},
		{"create table t(id int not null auto_increment, c int auto_increment, key (id, c))", true,
			errors.New("[autoid:1075]Incorrect table definition; there can be only one auto column and it must be defined as a key")},
		{"create table t(id int not null auto_increment, c int, key (c, id))", true, nil},
		{"create table t(id decimal auto_increment, key (id))", true,
			errors.New("Incorrect column specifier for column 'id'")},
		{"create table t0 (c int(10), c1 date auto_increment default (current_date()))", true,
			errors.New("[types:1067]Invalid default value for 'c1'")},
		{"create table t(id float auto_increment, key (id))", true, nil},
		{"create table t(id int auto_increment) ENGINE=MYISAM", true, nil},
		{"create table t(a int primary key, b int, c varchar(10), d char(256));", true,
			errors.New("[types:1074]Column length too big for column 'd' (max = 255); use BLOB or TEXT instead")},
		{"create index ib on t(b,a,b);", true, errors.New("[schema:1060]Duplicate column name 'b'")},
		{"alter table t add index idx(a, b, A)", true, errors.New("[schema:1060]Duplicate column name 'A'")},
		{"create table t (a int, b int, index(a, b, A))", true, errors.New("[schema:1060]Duplicate column name 'A'")},
		{"create table t (a int, b int, key(a, b, A))", true, errors.New("[schema:1060]Duplicate column name 'A'")},
		{"create table t (a int, b int, unique(a, b, A))", true, errors.New("[schema:1060]Duplicate column name 'A'")},
		{"create table t (a int, b int, unique key(a, b, A))", true, errors.New("[schema:1060]Duplicate column name 'A'")},
		{"create table t (a int, b int, unique index(a, b, A))", true, errors.New("[schema:1060]Duplicate column name 'A'")},
		{"create table t(c1 int not null primary key, c2 int not null primary key)", true,
			errors.New("[schema:1068]Multiple primary key defined")},
		{"create table t(c1 int not null primary key, c2 int not null, primary key(c1))", true,
			errors.New("[schema:1068]Multiple primary key defined")},
		{"create table t(c1 int not null, c2 int not null, primary key(c1), primary key(c2))", true,
			errors.New("[schema:1068]Multiple primary key defined")},
		{"alter table t auto_increment=1", true, nil},
		{"alter table t add column c int auto_increment key, auto_increment=10", true, nil},
		{"alter table t add column c int auto_increment key", true, nil},
		{"alter table t add column char4294967295 char(255)", true, nil},
		{"create table t (c float(53))", true, nil},
		{"alter table t add column c float(53)", true, nil},
		{"create table t (c set ('1','2','3','4','5','6','7','8','9','10','11','12','13','14','15','16','17','18','19','20','21','22','23','24','25','26','27','28','29','30','31','32','33','34','35','36','37','38','39','40','41','42','43','44','45','46','47','48','49','50','51','52','53','54','55','56','57','58','59','60','61','62','63','64'))", true, nil},
		{"alter table t add column c set ('1','2','3','4','5','6','7','8','9','10','11','12','13','14','15','16','17','18','19','20','21','22','23','24','25','26','27','28','29','30','31','32','33','34','35','36','37','38','39','40','41','42','43','44','45','46','47','48','49','50','51','52','53','54','55','56','57','58','59','60','61','62','63','64')", true, nil},
		{"create table t (c varchar(21845) CHARACTER SET utf8)", true, nil},
		{"create table t (c varchar(16383) CHARACTER SET utf8mb4)", true, nil},
		{"create table t (c varchar(65535) CHARACTER SET ascii)", true, nil},
		{"alter table t add column c varchar(21845) CHARACTER SET utf8", true, nil},
		{"alter table t add column c varchar(16383) CHARACTER SET utf8mb4", true, nil},
		{"alter table t add column c varchar(65535) CHARACTER SET ascii", true, nil},
		{"alter table t add column char4294967295 char(4294967295)", true,
			errors.New("[types:1074]Column length too big for column 'char4294967295' (max = 255); use BLOB or TEXT instead")},
		{"alter table t add column char4294967296 char(4294967296)", true,
			errors.New("[types:1439]Display width out of range for column 'char4294967296' (max = 4294967295)")},
		{"create table t (c float(4294967296))", true,
			errors.New("[types:1439]Display width out of range for column 'c' (max = 4294967295)")},
		{"alter table t add column c float(4294967296)", true,
			errors.New("[types:1439]Display width out of range for column 'c' (max = 4294967295)")},
		{"create table t (set65 set ('1','2','3','4','5','6','7','8','9','10','11','12','13','14','15','16','17','18','19','20','21','22','23','24','25','26','27','28','29','30','31','32','33','34','35','36','37','38','39','40','41','42','43','44','45','46','47','48','49','50','51','52','53','54','55','56','57','58','59','60','61','62','63','64','65'))", true,
			errors.New("[types:1097]Too many strings for column set65 and SET")},
		{"alter table t add column set65 set ('1','2','3','4','5','6','7','8','9','10','11','12','13','14','15','16','17','18','19','20','21','22','23','24','25','26','27','28','29','30','31','32','33','34','35','36','37','38','39','40','41','42','43','44','45','46','47','48','49','50','51','52','53','54','55','56','57','58','59','60','61','62','63','64','65')", true,
			errors.New("[types:1097]Too many strings for column set65 and SET")},
		{"create table t (c varchar(4294967295) CHARACTER SET utf8)", true,
			errors.New("[types:1074]Column length too big for column 'c' (max = 21845); use BLOB or TEXT instead")},
		{"create table t (c varchar(4294967295) CHARACTER SET utf8mb4)", true,
			errors.New("[types:1074]Column length too big for column 'c' (max = 16383); use BLOB or TEXT instead")},
		{"create table t (c varchar(4294967295) CHARACTER SET ascii)", true,
			errors.New("[types:1074]Column length too big for column 'c' (max = 65535); use BLOB or TEXT instead")},
		{"alter table t add column c varchar(4294967295) CHARACTER SET utf8", true,
			errors.New("[types:1074]Column length too big for column 'c' (max = 21845); use BLOB or TEXT instead")},
		{"alter table t add column c varchar(4294967295) CHARACTER SET utf8mb4;", true,
			errors.New("[types:1074]Column length too big for column 'c' (max = 16383); use BLOB or TEXT instead")},
		{"alter table t add column c varchar(4294967295) CHARACTER SET ascii", true,
			errors.New("[types:1074]Column length too big for column 'c' (max = 65535); use BLOB or TEXT instead")},
		{"create table t", false, dbterror.ErrTableMustHaveColumns},
		{"create table t (unique(c))", false, dbterror.ErrTableMustHaveColumns},

		{"create table `t ` (a int)", true, errors.New("[ddl:1103]Incorrect table name 't '")},
		{"create table `` (a int)", true, errors.New("[ddl:1103]Incorrect table name ''")},
		{"create table t (`` int)", true, errors.New("[ddl:1166]Incorrect column name ''")},
		{"create table t (`a ` int)", true, errors.New("[ddl:1166]Incorrect column name 'a '")},
		{"drop table if exists ``", true, errors.New("[ddl:1103]Incorrect table name ''")},
		{"drop table `t `", true, errors.New("[ddl:1103]Incorrect table name 't '")},
		{"create database ``", true, errors.New("[ddl:1102]Incorrect database name ''")},
		{"create database `test `", true, errors.New("[ddl:1102]Incorrect database name 'test '")},
		{"alter database collate = 'utf8mb4_bin'", true, nil},
		{"alter database `` collate = 'utf8mb4_bin'", true, errors.New("[ddl:1102]Incorrect database name ''")},
		{"alter database `test ` collate = 'utf8mb4_bin'", true, errors.New("[ddl:1102]Incorrect database name 'test '")},
		{"drop database ``", true, errors.New("[ddl:1102]Incorrect database name ''")},
		{"drop database `test `", true, errors.New("[ddl:1102]Incorrect database name 'test '")},
		{"alter table `t ` add column c int", true, errors.New("[ddl:1103]Incorrect table name 't '")},
		{"alter table `` add column c int", true, errors.New("[ddl:1103]Incorrect table name ''")},
		{"alter table t rename `t ` ", true, errors.New("[ddl:1103]Incorrect table name 't '")},
		{"alter table t rename `` ", true, errors.New("[ddl:1103]Incorrect table name ''")},
		{"alter table t add column `c ` int", true, errors.New("[ddl:1166]Incorrect column name 'c '")},
		{"alter table t add column `` int", true, errors.New("[ddl:1166]Incorrect column name ''")},
		{"alter table t change column a `` int", true, errors.New("[ddl:1166]Incorrect column name ''")},
		{"alter table t change column a `a ` int", true, errors.New("[ddl:1166]Incorrect column name 'a '")},
		{"create index idx on `t ` (a)", true, errors.New("[ddl:1103]Incorrect table name 't '")},
		{"create index idx on  `` (a)", true, errors.New("[ddl:1103]Incorrect table name ''")},
		{"rename table t to ``", false, errors.New("[ddl:1103]Incorrect table name ''")},
		{"rename table `` to t", false, errors.New("[ddl:1103]Incorrect table name ''")},

		// issue 3844
		{`create table t (a set("a, b", "c, d"))`, true, errors.New("[types:1367]Illegal set 'a, b' value found during parsing")},
		{`alter table t add column a set("a, b", "c, d")`, true, errors.New("[types:1367]Illegal set 'a, b' value found during parsing")},
		// issue 3843
		{"create index `primary` on t (i)", true, errors.New("[ddl:1280]Incorrect index name 'primary'")},
		{"alter table t add index `primary` (i)", true, errors.New("[ddl:1280]Incorrect index name 'primary'")},

		// issue 2273
		{"create table t(a char, b char, c char, d char, e char, f char, g char, h char ,i char, j char, k int, l char ,m char , n char, o char , p char, q char, index(a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,p,q))", true, errors.New("[schema:1070]Too many key parts specified; max 16 parts allowed")},

		// issue #4429
		{"CREATE TABLE `t` (`a` date DEFAULT now());", false, types.ErrInvalidDefault},
		{"CREATE TABLE `t` (`a` timestamp DEFAULT now());", false, nil},
		{"CREATE TABLE `t` (`a` datetime DEFAULT now());", false, nil},
		{"CREATE TABLE `t` (`a` int DEFAULT now());", false, types.ErrInvalidDefault},
		{"CREATE TABLE `t` (`a` float DEFAULT now());", false, types.ErrInvalidDefault},
		{"CREATE TABLE `t` (`a` varchar(10) DEFAULT now());", false, types.ErrInvalidDefault},
		{"CREATE TABLE `t` (`a` double DEFAULT 1.0 DEFAULT now() DEFAULT 2.0 );", false, nil},

		{`explain format = "xx" select 100;`, false, plannererrors.ErrUnknownExplainFormat.GenWithStackByArgs("xx")},

		// issue 4472
		{`select sum(distinct(if('a', (select adddate(elt(999, count(*)), interval 1 day)), .1))) as foo;`, true, nil},
		{`select sum(1 in (select count(1)))`, true, nil},

		// issue 5529
		{"CREATE TABLE `t` (`id` int(11) NOT NULL AUTO_INCREMENT, `a` decimal(100,4) DEFAULT NULL, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_bin", false, types.ErrTooBigPrecision},
		{"CREATE TABLE `t` (`id` int(11) NOT NULL AUTO_INCREMENT, `a` decimal(65,4) DEFAULT NULL, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_bin", true, nil},
		{"CREATE TABLE `t` (`id` int(11) NOT NULL AUTO_INCREMENT, `a` decimal(65,31) DEFAULT NULL, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_bin", false, types.ErrTooBigScale},
		{"CREATE TABLE `t` (`id` int(11) NOT NULL AUTO_INCREMENT, `a` decimal(66,31) DEFAULT NULL, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_bin", false, types.ErrTooBigScale},
		{"alter table t modify column a DECIMAL(66,30);", false, types.ErrTooBigPrecision},
		{"alter table t modify column a DECIMAL(65,31);", false, types.ErrTooBigScale},
		{"alter table t modify column a DECIMAL(65,30);", true, nil},

		{"CREATE TABLE t (a float(255, 30))", true, nil},
		{"CREATE TABLE t (a double(255, 30))", true, nil},
		{"CREATE TABLE t (a float(256, 30))", false, types.ErrTooBigDisplayWidth},
		{"CREATE TABLE t (a float(255, 31))", false, types.ErrTooBigScale},
		{"CREATE TABLE t (a double(256, 30))", false, types.ErrTooBigDisplayWidth},
		{"CREATE TABLE t (a double(255, 31))", false, types.ErrTooBigScale},

		// issue 20447
		{"CREATE TABLE t (a float(53))", true, nil},
		{"CREATE TABLE t (a float(54))", false, types.ErrWrongFieldSpec},
		{"CREATE TABLE t (a double)", true, nil},

		// FIXME: temporary 'not implemented yet' test for 'CREATE TABLE ... SELECT' (issue 4754)
		{"CREATE TABLE t SELECT * FROM u", false, errors.New("'CREATE TABLE ... SELECT' is not implemented yet")},
		{"CREATE TABLE t (m int) SELECT * FROM u", false, errors.New("'CREATE TABLE ... SELECT' is not implemented yet")},
		{"CREATE TABLE t IGNORE SELECT * FROM u UNION SELECT * from v", false, errors.New("'CREATE TABLE ... SELECT' is not implemented yet")},
		{"CREATE TABLE t (m int) REPLACE AS (SELECT * FROM u) UNION (SELECT * FROM v)", false, errors.New("'CREATE TABLE ... SELECT' is not implemented yet")},

		// issue 24309
		{"SELECT * FROM t INTO OUTFILE 'ttt' UNION SELECT * FROM u", false, plannererrors.ErrWrongUsage.GenWithStackByArgs("UNION", "INTO")},

		// Error caused by "Table 'test.u' doesn't exist".
		// {"(SELECT * FROM t INTO OUTFILE 'ttt') UNION SELECT * FROM u", false, plannererrors.ErrWrongUsage.GenWithStackByArgs("UNION", "INTO")},

		{"select * from ( select 1 ) a, (select 2) a;", false, plannererrors.ErrNonUniqTable},
		{"select * from ( select 1 ) a, (select 2) b, (select 3) a;", false, plannererrors.ErrNonUniqTable},
		{"select * from ( select 1 ) a, (select 2) b, (select 3) A;", false, plannererrors.ErrNonUniqTable},
		{"select * from ( select 1 ) a join (select 2) b join (select 3) a;", false, plannererrors.ErrNonUniqTable},
		{"select person.id from person inner join person on person.id = person.id;", false, plannererrors.ErrNonUniqTable},
		{"select * from ( select 1 ) a, (select 2) b;", true, nil},
		{"select * from (select * from ( select 1 ) a join (select 2) b) b join (select 3) a;", false, nil},
		{"select * from (select 1 ) a , (select 2) b, (select * from (select 3) a join (select 4) b) c;", false, nil},

		{"CREATE VIEW V (a,b,c) AS SELECT 1,1,3;", false, nil},
		{"CREATE VIEW V AS SELECT 5 INTO OUTFILE 'ttt'", true, dbterror.ErrViewSelectClause.GenWithStackByArgs("INFO")},
		{"CREATE VIEW V AS SELECT 5 FOR UPDATE", false, nil},
		{"CREATE VIEW V AS SELECT 5 LOCK IN SHARE MODE", false, nil},

		// issue 9464
		{"CREATE TABLE t1 (id INT NOT NULL, c1 VARCHAR(20) AS ('foo') VIRTUAL KEY NULL, PRIMARY KEY (id));", false, plannererrors.ErrUnsupportedOnGeneratedColumn},
		{"CREATE TABLE t1 (id INT NOT NULL, c1 VARCHAR(20) AS ('foo') VIRTUAL KEY NOT NULL, PRIMARY KEY (id));", false, plannererrors.ErrUnsupportedOnGeneratedColumn},
		{"create table t (a DOUBLE NULL, b_sto DOUBLE GENERATED ALWAYS AS (a + 2) STORED UNIQUE KEY NOT NULL PRIMARY KEY);", false, nil},

		// ~~issue 13032~~
		// Incompatible as designed here, see https://github.com/pingcap/tidb/issues/40580
		{"CREATE TABLE origin (a int primary key, b varchar(10), c int auto_increment);", true, nil},
		{"CREATE TABLE origin (a int auto_increment, b int key);", true, nil},
		{"CREATE TABLE origin (a int auto_increment, b int unique);", true, nil},
		{"CREATE TABLE origin (a int primary key auto_increment, b int);", false, nil},
		{"CREATE TABLE origin (a int unique auto_increment, b int);", false, nil},
		{"CREATE TABLE origin (a int key auto_increment, b int);", false, nil},

		// issue 18149
		{"CREATE TABLE t (a int, index ``(a));", true, errors.New("[ddl:1280]Incorrect index name ''")},
		{"CREATE TABLE t (a int, b int, index ``((a+1), (b+1)));", true, errors.New("[ddl:1280]Incorrect index name ''")},
		{"CREATE TABLE t (a int, key ``(a));", true, errors.New("[ddl:1280]Incorrect index name ''")},
		{"CREATE TABLE t (a int, b int, key ``((a+1), (b+1)));", true, errors.New("[ddl:1280]Incorrect index name ''")},
		{"CREATE TABLE t (a int, index(a));", false, nil},
		{"CREATE INDEX `` on t (a);", true, errors.New("[ddl:1280]Incorrect index name ''")},
		{"CREATE INDEX `` on t ((lower(a)));", true, errors.New("[ddl:1280]Incorrect index name ''")},

		// issue 21082
		{"CREATE TABLE t (a int) ENGINE=Unknown;", false, dbterror.ErrUnknownEngine},
		{"CREATE TABLE t (a int) ENGINE=InnoDB;", false, nil},
		{"CREATE TABLE t (a int);", false, nil},
		{"ALTER TABLE t ENGINE=InnoDB;", false, nil},
		{"ALTER TABLE t ENGINE=Unknown;", false, dbterror.ErrUnknownEngine},

		// issue 20295
		// issue 11193
		{"select cast(1.23 as decimal(65,65))", true, types.ErrTooBigScale.GenWithStackByArgs(65, "1.23", mysql.MaxDecimalScale)},
		{"select CONVERT( 2, DECIMAL(62,60) )", true, types.ErrTooBigScale.GenWithStackByArgs(60, "2", mysql.MaxDecimalScale)},
		{"select CONVERT( 2, DECIMAL(66,29) )", true, types.ErrTooBigPrecision.GenWithStackByArgs(66, "2", mysql.MaxDecimalWidth)},
		{"select CONVERT( 2, DECIMAL(28,29) )", true, types.ErrMBiggerThanD.GenWithStackByArgs("2")},
		{"select CONVERT( 2, DECIMAL(30,65) )", true, types.ErrMBiggerThanD.GenWithStackByArgs("2")},
		{"select CONVERT( 2, DECIMAL(66,99) )", true, types.ErrMBiggerThanD.GenWithStackByArgs("2")},

		// issue 34713
		{"SELECT CAST(1 AS DATETIME(7));", true, types.ErrTooBigPrecision.GenWithStackByArgs(7, "CAST", types.MaxFsp)},
		{"SELECT CAST(1 AS DATETIME(31));", true, types.ErrTooBigPrecision.GenWithStackByArgs(31, "CAST", types.MaxFsp)},

		// TABLESAMPLE
		{"select * from t tablesample regions();", false, nil},
		{"select * from t tablesample regions(0 rows);", false, expression.ErrInvalidTableSample},
		{"select * from t tablesample regions(0 percent);", false, expression.ErrInvalidTableSample},
		{"select * from t tablesample regions(100 percent);", false, expression.ErrInvalidTableSample},
		{"select * from t tablesample regions(1);", false, expression.ErrInvalidTableSample},
		{"select * from t tablesample regions() repeatable (0);", false, expression.ErrInvalidTableSample},
		{"select * from t tablesample regions(1 rows) repeatable (1);", false, expression.ErrInvalidTableSample},
		{"select * from t tablesample regions(? rows);", true, expression.ErrInvalidTableSample},
		{"select * from t tablesample regions() repeatable (?);", true, expression.ErrInvalidTableSample},
		{"select * from t tablesample bernoulli();", false, expression.ErrInvalidTableSample},
		{"select * from t tablesample bernoulli(10 rows);", false, expression.ErrInvalidTableSample},
		{"select * from t tablesample bernoulli(23 percent) repeatable (23);", false, expression.ErrInvalidTableSample},
		{"select * from t tablesample system() repeatable (10);", false, expression.ErrInvalidTableSample},

		// issue 45674
		{"alter table t2 add (b int)", true, nil},
		{"alter table t2 add (b int)", false, infoschema.ErrTableNotExists.GenWithStackByArgs("test", "t2")},
		{"create index x on t2(x)", true, nil},
		{"create index x on t2(x)", false, infoschema.ErrTableNotExists.GenWithStackByArgs("test", "t2")},

		// Invalid usages of columnar indexes
		// Note: USING VECTOR is currently not introduced yet.
		{"ALTER TABLE t ADD VECTOR INDEX (a, (VEC_COSINE_DISTANCE(a))) USING HNSW COMMENT 'a'", false, errors.New(`[ddl:8200]VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))`)},
		{"ALTER TABLE t ADD VECTOR INDEX ((VEC_COSINE_DISTANCE(a))) USING HYPO COMMENT 'a'", false, errors.New(`[ddl:8200]'USING HYPO' is not supported for VECTOR INDEX`)},
		{"ALTER TABLE t ADD COLUMNAR INDEX (a)", false, errors.New(`[ddl:8200]COLUMNAR INDEX must specify 'USING <index_type>'`)},
		{"ALTER TABLE t ADD COLUMNAR INDEX (a, b) USING INVERTED COMMENT 'a'", false, errors.New(`[ddl:8200]COLUMNAR INDEX of INVERTED type must specify one column name`)},
		{"ALTER TABLE t ADD COLUMNAR INDEX (a) USING HYPO COMMENT 'a'", false, errors.New(`[ddl:8200]'USING HYPO' is not supported for COLUMNAR INDEX`)},
		{"ALTER TABLE t ADD COLUMNAR INDEX ((a - 1)) USING HYPO COMMENT 'a'", false, errors.New(`[ddl:8200]'USING HYPO' is not supported for COLUMNAR INDEX`)},
		{"ALTER TABLE t ADD INDEX (a) USING HNSW", false, errors.New(`[ddl:8200]'USING HNSW' can be only used for VECTOR INDEX`)},
		{"ALTER TABLE t ADD INDEX (a) USING INVERTED", false, errors.New(`[ddl:8200]'USING INVERTED' can be only used for COLUMNAR INDEX`)},
		// {"ALTER TABLE t ADD INDEX (a) USING VECTOR", false, errors.New(`[ddl:8200]'USING VECTOR' can be only used for COLUMNAR INDEX`)},
		{"ALTER TABLE t ADD FULLTEXT INDEX (a) WITH PARSER foo", false, errors.New(`[ddl:8200]Unsupported parser 'foo'`)},
		{"ALTER TABLE t ADD FULLTEXT INDEX (a) USING HNSW", false, errors.New(`[ddl:8200]'USING HNSW' is not supported for FULLTEXT INDEX`)},
		{"CREATE VECTOR INDEX idx ON t (a) USING HNSW ", false, errors.New(`[ddl:8200]VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))`)},
		{"CREATE VECTOR INDEX idx ON t (a, b) USING HNSW", false, errors.New(`[ddl:8200]VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))`)},
		{"CREATE VECTOR INDEX idx ON t ((VEC_COSINE_DISTANCE(a))) TYPE BTREE", false, errors.New(`[ddl:8200]'USING BTREE' is not supported for VECTOR INDEX`)},
		{"CREATE VECTOR INDEX idx ON t ((VEC_COSINE_DISTANCE(a)), a) USING HNSW", false, errors.New(`[ddl:8200]VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))`)},
		{"CREATE VECTOR INDEX idx ON t (a, (VEC_COSINE_DISTANCE(a))) USING HNSW", false, errors.New(`[ddl:8200]VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))`)},
		{"CREATE VECTOR INDEX ident ON d_n.t_n ( ident , ident2 ASC ) TYPE HNSW", false, errors.New(`[ddl:8200]VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))`)},
		{"CREATE UNIQUE INDEX ident USING HNSW ON d_n.t_n ( ident , ident2 ASC )", false, errors.New(`[ddl:8200]'USING HNSW' can be only used for VECTOR INDEX`)},
		{"CREATE INDEX ident USING HNSW ON d_n.t_n ( ident )", false, errors.New(`[ddl:8200]'USING HNSW' can be only used for VECTOR INDEX`)},
		{"CREATE INDEX ident USING INVERTED ON d_n.t_n ( ident )", false, errors.New(`[ddl:8200]'USING INVERTED' can be only used for COLUMNAR INDEX`)},
		// {"CREATE INDEX ident USING VECTOR ON d_n.t_n ( ident )", false, errors.New(`[ddl:8200]'USING VECTOR' can be only used for COLUMNAR INDEX`)},
		{"CREATE COLUMNAR INDEX ident USING HNSW ON d_n.t_n ( ident )", false, errors.New(`[ddl:8200]'USING HNSW' is not supported for COLUMNAR INDEX`)},
		{"CREATE VECTOR INDEX ident USING HNSW ON d_n.t_n ( ident )", false, errors.New(`[ddl:8200]VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))`)},
		// {"CREATE VECTOR INDEX ident USING VECTOR ON d_n.t_n ((VEC_L2_DISTANCE(ident)))", false, errors.New(`[ddl:8200]'USING VECTOR' is not supported for VECTOR INDEX`)},
		{"CREATE COLUMNAR INDEX ident ON d_n.t_n ((VEC_L2_DISTANCE(ident)))", false, errors.New(`[ddl:8200]COLUMNAR INDEX must specify 'USING <index_type>'`)},
		{"CREATE COLUMNAR INDEX ident ON d_n.t_n (ident)", false, errors.New(`[ddl:8200]COLUMNAR INDEX must specify 'USING <index_type>'`)},
		{"CREATE COLUMNAR INDEX ident USING HNSW ON d_n.t_n ((VEC_L2_DISTANCE(ident)))", false, errors.New(`[ddl:8200]'USING HNSW' is not supported for COLUMNAR INDEX`)},
		// {"CREATE COLUMNAR INDEX ident USING VECTOR ON d_n.t_n (ident)", false, errors.New(`[ddl:8200]VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))`)},
		{"CREATE COLUMNAR INDEX ident USING INVERTED ON d_n.t_n ((VEC_L2_DISTANCE(ident)))", false, errors.New(`[ddl:8200]COLUMNAR INDEX of INVERTED type must specify one column name`)},
		{"CREATE FULLTEXT INDEX ident ON d_n.t_n (ident) WITH PARSER foo", false, errors.New(`[ddl:8200]Unsupported parser 'foo'`)},
		{"CREATE FULLTEXT INDEX ident ON d_n.t_n (ident) USING HNSW", false, errors.New(`[ddl:8200]'USING HNSW' is not supported for FULLTEXT INDEX`)},
		{"CREATE TABLE t(a int, b vector(3), UNIQUE INDEX(b) USING HNSW)", false, errors.New(`[ddl:8200]'USING HNSW' can be only used for VECTOR INDEX`)},
		{"CREATE TABLE t(a int, b vector(3), UNIQUE INDEX(b) USING INVERTED)", false, errors.New(`[ddl:8200]'USING INVERTED' can be only used for COLUMNAR INDEX`)},
		// {"CREATE TABLE t(a int, b vector(3), UNIQUE INDEX(b) USING VECTOR)", false, errors.New(`[ddl:8200]'USING VECTOR' can be only used for COLUMNAR INDEX`)},
		{"CREATE TABLE t(a int, b vector(3), VECTOR INDEX(b) USING HNSW)", false, errors.New(`[ddl:8200]VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))`)},
		{"CREATE TABLE t(a int, b vector(3), VECTOR INDEX(a, b) USING HNSW)", false, errors.New(`[ddl:8200]VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))`)},
		{"CREATE TABLE t(a int, b vector(3), VECTOR INDEX((VEC_COSINE_DISTANCE(b))) USING HASH)", false, errors.New(`[ddl:8200]'USING HASH' is not supported for VECTOR INDEX`)},
		{"CREATE TABLE t(a int, b vector(3), VECTOR INDEX(a, (VEC_COSINE_DISTANCE(b))) USING HNSW)", false, errors.New(`[ddl:8200]VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))`)},
		{"CREATE TABLE t(a int, b vector(3), VECTOR INDEX((VEC_COSINE_DISTANCE(b)), a) USING HNSW)", false, errors.New(`[ddl:8200]VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))`)},
		{"CREATE TABLE t(a int, COLUMNAR INDEX(b))", false, errors.New(`[ddl:8200]COLUMNAR INDEX must specify 'USING <index_type>'`)},
		{"CREATE TABLE t(a int, COLUMNAR INDEX(b) USING HNSW)", false, errors.New(`[ddl:8200]'USING HNSW' is not supported for COLUMNAR INDEX`)},
		// {"CREATE TABLE t(a int, COLUMNAR INDEX(b) USING VECTOR)", false, errors.New(`[ddl:8200]VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))`)},
		{"CREATE TABLE t(c TEXT, FULLTEXT INDEX (t) WITH PARSER foo)", false, errors.New(`[ddl:8200]Unsupported parser 'foo'`)},
		{"CREATE TABLE t(c TEXT, FULLTEXT INDEX (t) USING HNSW)", false, errors.New(`[ddl:8200]'USING HNSW' is not supported for FULLTEXT INDEX`)},
		{"CREATE TABLE t(g POINT NOT NULL SRID 4326, SPATIAL KEY sk (g))", false, errors.New(`[ddl:8200]SPATIAL index is not supported`)},
		{"CREATE TABLE t(g GEOMETRY NOT NULL, SPATIAL INDEX (g))", false, errors.New(`[ddl:8200]SPATIAL index is not supported`)},
		{"CREATE TABLE t(g GEOMETRY NOT NULL, SPATIAL (g))", false, errors.New(`[ddl:8200]SPATIAL index is not supported`)},
		{"ALTER TABLE t ADD SPATIAL INDEX ai (g)", false, errors.New(`[ddl:8200]SPATIAL index is not supported`)},
		{"SELECT CAST(0x00000000010100000000000000000000000000000000000000 AS POINT)", false, errors.New(`[planner:1235]This version of TiDB doesn't yet support 'spatial type casts'`)},
		{"SELECT CONVERT(0x00, MULTIPOLYGON)", false, errors.New(`[planner:1235]This version of TiDB doesn't yet support 'spatial type casts'`)},
		{"SELECT CAST('[]' AS POINT ARRAY)", false, errors.New(`[planner:1235]This version of TiDB doesn't yet support 'spatial type casts'`)},
		{"SELECT JSON_SUM_CRC32('[]' AS POINT ARRAY)", false, errors.New(`[planner:1235]This version of TiDB doesn't yet support 'spatial type casts'`)},

		// The following columnar index usages are valid, they only fail due to table not found.
		{"CREATE VECTOR INDEX ident USING HNSW ON d_n.t_n ((VEC_L2_DISTANCE(ident)))", false, errors.New(`[schema:1146]Table 'd_n.t_n' doesn't exist`)},
		{"CREATE VECTOR INDEX ident ON d_n.t_n ((VEC_L2_DISTANCE(ident)))", false, errors.New(`[schema:1146]Table 'd_n.t_n' doesn't exist`)},
		// {"CREATE COLUMNAR INDEX ident USING VECTOR ON d_n.t_n ((VEC_L2_DISTANCE(ident)))", false, errors.New(`[schema:1146]Table 'd_n.t_n' doesn't exist`)},
		{"CREATE FULLTEXT INDEX x ON ident (col_x)", false, errors.New(`[schema:1146]Table 'test.ident' doesn't exist`)},

		// LATERAL derived tables pass preprocessing; validation happens in the planner.
		{"SELECT * FROM t, LATERAL (SELECT t.a) AS dt", false, nil},
		{"SELECT * FROM t LEFT JOIN LATERAL (SELECT t.a) AS dt ON true", false, nil},

		// _tidb_commit_ts reads do not depend on tidb_mview_enable.
		{"SELECT _tidb_commit_ts FROM t WHERE a = 1", false, nil},
		{"SELECT a FROM t WHERE _tidb_commit_ts > 0", false, nil},
		{"SELECT _tidb_commit_ts FROM t UNION ALL SELECT _tidb_commit_ts FROM t", false, nil},
		{"UPDATE t SET a = a + 1 WHERE _tidb_commit_ts > 0", false, nil},
		{"UPDATE t SET a = (_tidb_commit_ts > 0)", false, nil},
		{"INSERT INTO t (a) SELECT _tidb_commit_ts FROM t", false, nil},
		{"UPDATE t SET t._tidb_commit_ts = 1", false,
			plannererrors.ErrInternal.GenWithStack("Usage of column name '_tidb_commit_ts' is not supported for now")},
		{"INSERT INTO t (_TIDB_COMMIT_TS) VALUES (1)", false,
			plannererrors.ErrInternal.GenWithStack("Usage of column name '_tidb_commit_ts' is not supported for now")},
		{"INSERT INTO t (_tidb_commit_ts) SELECT a FROM t", false,
			plannererrors.ErrInternal.GenWithStack("Usage of column name '_tidb_commit_ts' is not supported for now")},
		{"INSERT INTO t SET _tidb_commit_ts = 1", false,
			plannererrors.ErrInternal.GenWithStack("Usage of column name '_tidb_commit_ts' is not supported for now")},
		{"INSERT INTO t (a) VALUES (1) ON DUPLICATE KEY UPDATE _tidb_commit_ts = 1", false,
			plannererrors.ErrInternal.GenWithStack("Usage of column name '_tidb_commit_ts' is not supported for now")},
		{"DELETE FROM t WHERE _tidb_commit_ts > 0", false, nil},
	}

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	is := infoschema.MockInfoSchema([]*model.TableInfo{coretestsdk.MockSignedTable()})
	for _, tt := range tests {
		runSQL(t, tk.Session(), is, tt.sql, tt.inPrepare, tt.err)
	}

	// The same access boundary applies when materialized view DDL is enabled.
	tk.MustExec("set tidb_mview_enable = on")
	for _, sql := range []string{
		"SELECT _tidb_commit_ts FROM t WHERE a = 1",
		"SELECT a FROM t WHERE _tidb_commit_ts > 0",
		"SELECT _tidb_commit_ts FROM t UNION ALL SELECT _tidb_commit_ts FROM t",
		"UPDATE t SET a = a + 1 WHERE _tidb_commit_ts > 0",
		"DELETE FROM t WHERE _tidb_commit_ts > 0",
		"DELETE FROM t WHERE _tidb_commit_ts > 0 AND _tidb_commit_ts <= 1 LIMIT 1",
	} {
		runSQL(t, tk.Session(), is, sql, false, nil)
	}
	for _, sql := range []string{
		"UPDATE t SET _tidb_commit_ts = 1",
	} {
		runSQL(t, tk.Session(), is, sql, false,
			plannererrors.ErrInternal.GenWithStack("Usage of column name '_tidb_commit_ts' is not supported for now"))
	}
}

func TestForeignKey(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create table test.t1(a int, b int, c int)")
	tk.MustExec("create table test.t2(d int)")
	tk.MustExec("create database test2")
	tk.MustExec("create table test2.t(e int)")

	is := dom.InfoSchema()
	runSQL(t, tk.Session(), is, "ALTER TABLE test.t1 ADD CONSTRAINT fk FOREIGN KEY (a) REFERENCES t2 (d)", false, nil)

	tk.MustExec("use test")
	runSQL(t, tk.Session(), is, "ALTER TABLE test.t1 ADD CONSTRAINT fk FOREIGN KEY (b) REFERENCES t2 (d)", false, nil)
	runSQL(t, tk.Session(), is, "ALTER TABLE test.t1 ADD CONSTRAINT fk FOREIGN KEY (c) REFERENCES test2.t (e)", false, nil)
}

func TestDropGlobalTempTable(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table tb(id int);")
	tk.MustExec("create global temporary table temp(id int) on commit delete rows;")
	tk.MustExec("create global temporary table temp1(id int) on commit delete rows;")
	tk.MustExec("create temporary table ltemp1(id int);")
	tk.MustExec("create database test2")
	tk.MustExec("create global temporary table test2.temp2(id int) on commit delete rows;")

	is := tk.Session().GetInfoSchema().(infoschema.InfoSchema)
	runSQL(t, tk.Session(), is, "drop global temporary table tb;", false, plannererrors.ErrDropTableOnTemporaryTable)
	runSQL(t, tk.Session(), is, "drop global temporary table temp", false, nil)
	runSQL(t, tk.Session(), is, "drop global temporary table test.tb;", false, plannererrors.ErrDropTableOnTemporaryTable)
	runSQL(t, tk.Session(), is, "drop global temporary table test.temp1", false, nil)
	runSQL(t, tk.Session(), is, "drop global temporary table ltemp1", false, plannererrors.ErrDropTableOnTemporaryTable)
	runSQL(t, tk.Session(), is, "drop global temporary table test.ltemp1", false, plannererrors.ErrDropTableOnTemporaryTable)
	runSQL(t, tk.Session(), is, "drop global temporary table temp, temp1", false, nil)
	runSQL(t, tk.Session(), is, "drop global temporary table temp, tb", false, plannererrors.ErrDropTableOnTemporaryTable)
	runSQL(t, tk.Session(), is, "drop global temporary table temp, ltemp1", false, plannererrors.ErrDropTableOnTemporaryTable)
	runSQL(t, tk.Session(), is, "drop global temporary table test2.temp2, temp1", false, nil)
}

// For issue #30328
func TestLargeVarcharAutoConv(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	is := infoschema.MockInfoSchema([]*model.TableInfo{coretestsdk.MockSignedTable()})
	runSQL(t, tk.Session(), is, "CREATE TABLE t1(a varbinary(70000), b varchar(70000000))", false,
		errors.New("[types:1074]Column length too big for column 'a' (max = 65535); use BLOB or TEXT instead"))

	tk.MustExec("SET sql_mode = 'NO_ENGINE_SUBSTITUTION'")
	runSQL(t, tk.Session(), is, "CREATE TABLE t1(a varbinary(70000), b varchar(70000000));", false, nil)
	runSQL(t, tk.Session(), is, "CREATE TABLE t1(a varbinary(70000), b varchar(70000000) charset utf8mb4);", false, nil)
	warnCnt := tk.Session().GetSessionVars().StmtCtx.WarningCount()
	// It is only 3. For the first stmt, charset of column b is not resolved, so ddl will append a warning for it
	require.Equal(t, uint16(3), warnCnt)
	warns := tk.Session().GetSessionVars().StmtCtx.GetWarnings()
	for i := range warns {
		require.True(t, terror.ErrorEqual(warns[i].Err, dbterror.ErrAutoConvert))
	}
}

func TestPreprocessCTE(t *testing.T) {
	t.Run("SequenceWithCTE", func(t *testing.T) {
		// Regression for https://github.com/pingcap/tidb/issues/74684.
		store := testkit.CreateMockStore(t)
		for _, cache := range []string{"OFF", "ON"} {
			t.Run(cache, func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("set tidb_enable_prepared_plan_cache = " + cache)
				tk.MustExec("create database seq_a")
				tk.MustExec("create database seq_b")
				defer tk.MustExec("drop database seq_a")
				defer tk.MustExec("drop database seq_b")
				tk.MustExec("use seq_a")
				tk.MustExec("create sequence s start with 1")
				tk.MustExec("create sequence seq_b.s start with 101")
				tk.MustExec("prepare p_plain from 'select nextval(s)'")
				tk.MustExec("prepare p_cte from 'with s as (select 1 as n) select nextval(s)'")
				tk.MustExec("prepare p_both from 'with s as (select 1 as n) select s.n, nextval(s) from s'")
				tk.MustExec("prepare p_next from 'with s as (select 1 as n) select next value for s'")
				tk.MustExec("prepare p_qualified from 'with s as (select 1 as n) select nextval(seq_a.s)'")
				tk.MustExec("prepare p_last from 'with s as (select 1 as n) select lastval(s)'")
				tk.MustExec("prepare p_set from 'with s as (select 1 as n) select setval(s, 200)'")

				tk.MustExec("use seq_b")
				tk.MustQuery("execute p_plain").Check(testkit.Rows("1"))
				tk.MustQuery("execute p_cte").Check(testkit.Rows("2"))
				tk.MustQuery("execute p_cte").Check(testkit.Rows("3"))
				if cache == "ON" {
					tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
				}
				// A schema version change forces planCachePreprocess to revisit the AST.
				tk.MustExec("create table unrelated (a int)")
				tk.MustQuery("execute p_cte").Check(testkit.Rows("4"))
				tk.MustQuery("execute p_both").Check(testkit.Rows("1 5"))
				tk.MustQuery("execute p_next").Check(testkit.Rows("6"))
				tk.MustQuery("execute p_qualified").Check(testkit.Rows("7"))
				tk.MustQuery("select nextval(seq_b.s)").Check(testkit.Rows("101"))
				tk.MustQuery("execute p_last").Check(testkit.Rows("7"))
				tk.MustQuery("execute p_set").Check(testkit.Rows("200"))
				tk.MustQuery("select nextval(seq_a.s), nextval(seq_b.s)").Check(testkit.Rows("201 102"))
			})
		}
	})

	t.Run("SequenceArguments", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("create database seq_a")
		tk.MustExec("use seq_a")
		tk.MustExec("create sequence s")
		tk.MustQuery("with s as (select 'seq_a.s' as n) select `nextval`((select n from s))").Check(testkit.Rows("1"))
		tk.MustGetErrCode("select `nextval`()", mysql.ErrWrongParamcountToNativeFct)

		tk.MustExec("create table t (a bigint default nextval(s))")
		tk.MustExec("insert into t values ()")
		tk.MustQuery("select a from t").Check(testkit.Rows("2"))
		tk.MustQuery("select `nextval`((select 'seq_a.s' from t))").Check(testkit.Rows("3"))
		tk.MustExec("drop sequence s")
		tk.MustExec("create table s (n int)")
		tk.MustGetErrCode("prepare p from 'with s as (select 1 as n) select nextval(s)'", mysql.ErrWrongObject)
	})

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("drop table if exists t, t1, t2;")
	tk.MustExec("create table t  (c int);insert into t values (1), (2), (3), (4), (5);")
	tk.MustExec("create table t1 (a int);insert into t1 values (0), (1), (2), (3), (4);")
	tk.MustExec("create table t2 (b int);insert into t2 values (1), (2), (3), (4), (5);")
	tk.MustExec("create table t11111 (d int);insert into t11111 values (1), (2), (3), (4), (5);")
	tk.MustExec("drop table if exists tbl_1;\nCREATE TABLE `tbl_1` (\n  `col_2` char(65) CHARACTER SET utf8 COLLATE utf8_bin DEFAULT NULL,\n  `col_3` int(11) NOT NULL\n);")
	testCases := []struct {
		before string
		after  string
	}{
		{
			"create view v1 as WITH t1 as (select a from t2 where t2.a=3 union select t2.a+1 from t1,t2 where t1.a=t2.a) select * from t1;",
			"CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `test`.`v1` AS WITH `t1` AS (SELECT `a` FROM `test`.`t2` WHERE `t2`.`a`=3 UNION SELECT `t2`.`a`+1 FROM (`test`.`t1`) JOIN `test`.`t2` WHERE `t1`.`a`=`t2`.`a`) SELECT * FROM `t1`",
		},
		{
			"WITH t1 AS ( SELECT(WITH t1 AS ( WITH qn AS ( SELECT 10 * a AS a FROM t1 ) SELECT 10 * a AS a FROM qn ) SELECT *  FROM t1  LIMIT 1  )  FROM t2  WHERE t2.b = 3 UNION SELECT t2.b + 1  FROM t1, t2 WHERE t1.a = t2.b) SELECT * FROM t1",
			"WITH `t1` AS (SELECT (WITH `t1` AS (WITH `qn` AS (SELECT 10*`a` AS `a` FROM `test`.`t1`) SELECT 10*`a` AS `a` FROM `qn`) SELECT * FROM `t1` LIMIT 1) FROM `test`.`t2` WHERE `t2`.`b`=3 UNION SELECT `t2`.`b`+1 FROM (`test`.`t1`) JOIN `test`.`t2` WHERE `t1`.`a`=`t2`.`b`) SELECT * FROM `t1`",
		},
		{
			"with recursive cte_8932 (col_34891,col_34892) AS ( with recursive cte_8932 (col_34893,col_34894,col_34895) AS ( with tbl_1 (col_34896,col_34897,col_34898,col_34899) AS ( select 1, \"2\",3,col_3 from tbl_1 ) select cte_as_8958.col_34896,cte_as_8958.col_34898,cte_as_8958.col_34899 from tbl_1 as cte_as_8958 UNION DISTINCT select col_34893 + 1,concat(col_34894, 1),col_34895 + 1 from cte_8932 where col_34893 < 5 ) select cte_as_8959.col_34893,cte_as_8959.col_34895 from cte_8932 as cte_as_8959 ) select * from cte_8932 as cte_as_8960 order by cte_as_8960.col_34891,cte_as_8960.col_34892;",
			"WITH RECURSIVE `cte_8932` (`col_34891`, `col_34892`) AS (WITH RECURSIVE `cte_8932` (`col_34893`, `col_34894`, `col_34895`) AS (WITH `tbl_1` (`col_34896`, `col_34897`, `col_34898`, `col_34899`) AS (SELECT 1,_UTF8MB4'2',3,`col_3` FROM `test`.`tbl_1`) SELECT `cte_as_8958`.`col_34896`,`cte_as_8958`.`col_34898`,`cte_as_8958`.`col_34899` FROM `tbl_1` AS `cte_as_8958` UNION SELECT `col_34893`+1,CONCAT(`col_34894`, 1),`col_34895`+1 FROM `cte_8932` WHERE `col_34893`<5) SELECT `cte_as_8959`.`col_34893`,`cte_as_8959`.`col_34895` FROM `cte_8932` AS `cte_as_8959`) SELECT * FROM `cte_8932` AS `cte_as_8960` ORDER BY `cte_as_8960`.`col_34891`,`cte_as_8960`.`col_34892`",
		},
		{
			"with t1 as (with t11 as (select * from t) select * from t1, t2) select * from t1;",
			"WITH `t1` AS (WITH `t11` AS (SELECT * FROM `test`.`t`) SELECT * FROM (`test`.`t1`) JOIN `test`.`t2`) SELECT * FROM `t1`",
		},
		{
			"with t1 as (with t1 as (select * from t) select * from t1, t2) select * from t1;",
			"WITH `t1` AS (WITH `t1` AS (SELECT * FROM `test`.`t`) SELECT * FROM (`t1`) JOIN `test`.`t2`) SELECT * FROM `t1`",
		},
		{
			"WITH t1 AS ( WITH t1 AS ( SELECT * FROM t ) SELECT ( WITH t2 AS ( SELECT * FROM t ) SELECT * FROM t limit 1 ) FROM t1, t2 ) \n\nSELECT\n* \nFROM\n\tt1;",
			"WITH `t1` AS (WITH `t1` AS (SELECT * FROM `test`.`t`) SELECT (WITH `t2` AS (SELECT * FROM `test`.`t`) SELECT * FROM `test`.`t` LIMIT 1) FROM (`t1`) JOIN `test`.`t2`) SELECT * FROM `t1`",
		},
		{
			"WITH t123 AS (WITH t11111 AS ( SELECT * FROM test.t1 ) SELECT ( WITH t2 AS ( SELECT ( WITH t23 AS ( SELECT * FROM t11111 ) SELECT * FROM t23 LIMIT 1 ) FROM t11111 ) SELECT *  FROM t2  LIMIT 1  )  FROM t11111, test.t2 ) SELECT * FROM t11111;",
			"WITH `t123` AS (WITH `t11111` AS (SELECT * FROM `test`.`t1`) SELECT (WITH `t2` AS (SELECT (WITH `t23` AS (SELECT * FROM `t11111`) SELECT * FROM `t23` LIMIT 1) FROM `t11111`) SELECT * FROM `t2` LIMIT 1) FROM (`t11111`) JOIN `test`.`t2`) SELECT * FROM `test`.`t11111`",
		},
	}
	for _, tc := range testCases {
		stmts, warnings, err := parser.New().ParseSQL(tc.before)
		require.Len(t, warnings, 0)
		require.NoError(t, err)
		require.Len(t, stmts, 1)

		nodeW := resolve.NewNodeW(stmts[0])
		err = core.Preprocess(context.Background(), tk.Session(), nodeW)
		require.NoError(t, err)

		var rs strings.Builder
		err = stmts[0].Restore(format.NewRestoreCtx(format.DefaultRestoreFlags, &rs))
		require.NoError(t, err)
		require.Equal(t, tc.after, rs.String())
	}
}

func TestPreprocessCTEConsumerCountIsIdempotent(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("create sequence s")

	testCases := []struct {
		name          string
		sql           string
		consumerCount int
	}{
		{
			name:          "sequence argument is not a consumer",
			sql:           "with s as (select 1 as n) select s.n, nextval(s) from s",
			consumerCount: 1,
		},
		{
			name:          "single consumer",
			sql:           "with cte as (select * from t) select * from cte",
			consumerCount: 1,
		},
		{
			name:          "multiple consumers",
			sql:           "with cte as (select * from t) select * from cte c1 join cte c2",
			consumerCount: 2,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			stmt, err := parser.New().ParseOneStmt(testCase.sql, "", "")
			require.NoError(t, err)
			selectStmt := stmt.(*ast.SelectStmt)
			cte := selectStmt.With.CTEs[0]

			for range 2 {
				nodeW := resolve.NewNodeW(stmt)
				err = core.Preprocess(context.Background(), tk.Session(), nodeW)
				require.NoError(t, err)
				require.Equal(t, testCase.consumerCount, cte.ConsumerCount)
			}
		})
	}
}

func TestPreprocessDeleteFromWithAlias(t *testing.T) {
	// https://github.com/pingcap/tidb/issues/56726
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1(id int);")
	tk.MustExec(" create table t2(id int);")
	tk.MustExec("delete tt1 from t1 tt1,(select max(id) id from t2)tt2 where tt1.id<=tt2.id;")
	tk.MustExec("create global binding for delete tt1 from t1 tt1,(select max(id) id from t2)tt2 where tt1.id<=tt2.id using delete /*+ MAX_EXECUTION_TIME(10)*/ tt1 from t1 tt1,(select max(id) id from t2)tt2 where tt1.id<=tt2.id;")
}

func testSelectLockModes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (id int primary key)")
	defer tk.MustExec("drop table t")
	for _, noop := range []string{"OFF", "ON", "WARN"} {
		tk.MustExec("set session tidb_enable_noop_functions = " + noop)
		for _, suffix := range []string{"for update skip locked", "for share skip locked"} {
			tk.MustGetErrCode("select * from t where id = 7 "+suffix, mysql.ErrNotSupportedYet)
			tk.MustGetErrCode("select * from t "+suffix, mysql.ErrNotSupportedYet)
			tk.MustGetErrCode("prepare s from 'select * from t "+suffix+"'", mysql.ErrNotSupportedYet)
			tk.MustGetErrCode("create view v as select * from t "+suffix, mysql.ErrNotSupportedYet)
		}
	}
	tk.MustExec("set tidb_enable_noop_functions=off")
	tk.MustExec("insert into t values (1)")
	tk.MustContainErrMsg("select * from t for share", "tidb_enable_noop_functions alone does not lock rows")
	if kerneltype.IsNextGen() {
		tk.MustGetErrCode("set tidb_enable_select_for_share = ON", mysql.ErrWrongValueForVar)
		return
	}
	tk.MustQuery("select @@tidb_enable_select_for_share").Check(testkit.Rows("0"))
	tk.MustExec("set tidb_enable_select_for_share = ON")

	// Prepare under the native mode; each execution must use the current mode.
	tk.MustExec("prepare s from 'select id from t where id = 1 for share'")
	tk.MustQuery("execute s").Check(testkit.Rows("1"))
	tk.MustExec("set tidb_enable_select_for_share = OFF")
	tk.MustContainErrMsg("execute s", "LOCK IN SHARE MODE")
	tk.MustExec("set tidb_enable_noop_functions = ON")
	tk.MustQuery("execute s").Check(testkit.Rows("1"))
	tk.MustExec("set tidb_enable_select_for_share = ON")
	tk.MustExec("begin optimistic")
	tk.MustGetErrCode("execute s", mysql.ErrNotSupportedYet)
	tk.MustExec("rollback")
}
