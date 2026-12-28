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

//! LOAD DATA over the import controller. Every answer is Go master's.

/// The columns a load names, its SET expressions, division by zero under both
/// SQL modes, and compressed files that are not what their names say.
#[test]
fn load_data_answers_as_go() {
    super::run_load_data_cases(&[
        ("ex", "create table t (a int, b int, c int as (10 / a))", b"", "", ""),
        ("ex", "create table t2 (x int)", b"", "", ""),
        ("ex", "insert into t2 values (2), (4)", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (NoSuch)",
            b"1\t2\n3\t4\n",
            "ERR [1054]Unknown column 'NoSuch' in 'field list'",
            "[[Error 1054 Unknown column 'NoSuch' in 'field list']]",
        ),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a, _TIDB_ROWID)",
            b"1\t2\n3\t4\n",
            "ERR [1054]Unknown column '_TIDB_ROWID' in 'field list'",
            "[[Error 1054 Unknown column '_TIDB_ROWID' in 'field list']]",
        ),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a) set NoSuch = 1",
            b"1\t2\n3\t4\n",
            "ERR [1054]Unknown column 'NoSuch' in 'field list'",
            "[[Error 1054 Unknown column 'NoSuch' in 'field list']]",
        ),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a) set b = (select max(x) from t2)",
            b"1\t2\n3\t4\n",
            "ok affected=2 msg=\"Records: 2  Deleted: 0  Skipped: 0  Warnings: 2\"",
            "[[Warning 1262 Row 1 was truncated; it contained more data than there were input columns] [Warning 1262 Row 2 was truncated; it contained more data than there were input columns]]",
        ),
        ("q", "select * from t order by a, b", b"", "[[1 4 10] [3 4 3]]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a) set b = exists (select 1)",
            b"1\t2\n3\t4\n",
            "ok affected=2 msg=\"Records: 2  Deleted: 0  Skipped: 0  Warnings: 2\"",
            "[[Warning 1262 Row 1 was truncated; it contained more data than there were input columns] [Warning 1262 Row 2 was truncated; it contained more data than there were input columns]]",
        ),
        ("q", "select * from t order by a, b", b"", "[[1 1 10] [3 1 3]]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a, @v) set b = (select x from t2 where x = 4)",
            b"1\t2\n3\t4\n",
            "ok affected=2 msg=\"Records: 2  Deleted: 0  Skipped: 0  Warnings: 0\"",
            "",
        ),
        ("q", "select * from t order by a, b", b"", "[[1 4 10] [3 4 3]]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a) set b = (select x from t2)",
            b"1\t2\n3\t4\n",
            "ERR [1242]Subquery returns more than 1 row",
            "[[Error 1242 Subquery returns more than 1 row]]",
        ),
        ("q", "select * from t order by a, b", b"", "[]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a) set b = (select nosuch from t2)",
            b"1\t2\n3\t4\n",
            "ERR [1054]Unknown column 'nosuch' in 'field list'",
            "[[Error 1054 Unknown column 'nosuch' in 'field list']]",
        ),
        ("q", "select * from t order by a, b", b"", "[]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a) set b = (select 1, 2)",
            b"1\t2\n3\t4\n",
            "ERR [1241]Operand should contain 1 column(s)",
            "[[Error 1241 Operand should contain 1 column(s)]]",
        ),
        ("q", "select * from t order by a, b", b"", "[]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a) set b = (1, 2)",
            b"1\t2\n3\t4\n",
            "ERR [1241]Operand should contain 1 column(s)",
            "[[Error 1241 Operand should contain 1 column(s)]]",
        ),
        ("q", "select * from t order by a, b", b"", "[]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a) set b = default(a)",
            b"1\t2\n3\t4\n",
            "ERR [1054]Unknown column 'a' in 'field list'",
            "[[Error 1054 Unknown column 'a' in 'field list']]",
        ),
        ("q", "select * from t order by a, b", b"", "[]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a) set b = values(a)",
            b"1\t2\n3\t4\n",
            "ERR [1054]Unknown column 'a' in 'field list'",
            "[[Error 1054 Unknown column 'a' in 'field list']]",
        ),
        ("q", "select * from t order by a, b", b"", "[]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a) set b = row_number() over ()",
            b"1\t2\n3\t4\n",
            "ERR [3593]You cannot use the window function 'row_number' in this context.'",
            "[[Error 3593 You cannot use the window function 'row_number' in this context.']]",
        ),
        ("q", "select * from t order by a, b", b"", "[]", ""),
        ("ex", "delete from t", b"", "", ""),
        ("ex", "set sql_mode = ''", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a) set b = 1 / 0",
            b"1\t2\n3\t4\n",
            "ok affected=2 msg=\"Records: 2  Deleted: 0  Skipped: 0  Warnings: 4\"",
            "[[Warning 1262 Row 1 was truncated; it contained more data than there were input columns] [Warning 1262 Row 2 was truncated; it contained more data than there were input columns] [Warning 1365 Division by 0] [Warning 1365 Division by 0]]",
        ),
        ("q", "select * from t order by a, b", b"", "[[1 <nil> 10] [3 <nil> 3]]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t ",
            b"0\t2\n3\t4\n",
            "ok affected=2 msg=\"Records: 2  Deleted: 0  Skipped: 0  Warnings: 3\"",
            "[[Warning 1261 Row 1 doesn't contain data for all columns] [Warning 1365 Division by 0] [Warning 1261 Row 2 doesn't contain data for all columns]]",
        ),
        ("q", "select * from t order by a, b", b"", "[[0 2 <nil>] [3 4 3]]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a, @v) set b = @v / 0",
            b"1\t2\n3\t4\n",
            "ok affected=2 msg=\"Records: 2  Deleted: 0  Skipped: 0  Warnings: 2\"",
            "[[Warning 1365 Division by 0] [Warning 1365 Division by 0]]",
        ),
        ("q", "select * from t order by a, b", b"", "[[1 <nil> 10] [3 <nil> 3]]", ""),
        ("ex", "delete from t", b"", "", ""),
        ("ex", "set sql_mode = default", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a) set b = 1 / 0",
            b"1\t2\n3\t4\n",
            "ok affected=2 msg=\"Records: 2  Deleted: 0  Skipped: 0  Warnings: 4\"",
            "[[Warning 1262 Row 1 was truncated; it contained more data than there were input columns] [Warning 1262 Row 2 was truncated; it contained more data than there were input columns] [Warning 1365 Division by 0] [Warning 1365 Division by 0]]",
        ),
        ("q", "select * from t order by a, b", b"", "[[1 <nil> 10] [3 <nil> 3]]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t ",
            b"0\t2\n3\t4\n",
            "ok affected=2 msg=\"Records: 2  Deleted: 0  Skipped: 0  Warnings: 3\"",
            "[[Warning 1261 Row 1 doesn't contain data for all columns] [Warning 1365 Division by 0] [Warning 1261 Row 2 doesn't contain data for all columns]]",
        ),
        ("q", "select * from t order by a, b", b"", "[[0 2 <nil>] [3 4 3]]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x' into table t (a, @v) set b = @v / 0",
            b"1\t2\n3\t4\n",
            "ok affected=2 msg=\"Records: 2  Deleted: 0  Skipped: 0  Warnings: 2\"",
            "[[Warning 1365 Division by 0] [Warning 1365 Division by 0]]",
        ),
        ("q", "select * from t order by a, b", b"", "[[1 <nil> 10] [3 <nil> 3]]", ""),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x.gz' into table t ",
            b"plain",
            "ERR [1105]unexpected EOF",
            "[[Error 1105 unexpected EOF]]",
        ),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x.zst' into table t ",
            b"plain",
            "ERR [8160]Failed to read source files. Reason: invalid input: magic number mismatch. Only the following formats delimited text file (csv, tsv), parquet, sql are supported. Please provide the valid source file(s)",
            "[[Error 8160 Failed to read source files. Reason: invalid input: magic number mismatch. Only the following formats delimited text file (csv, tsv), parquet, sql are supported. Please provide the valid source file(s)]]",
        ),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x.snappy' into table t ",
            b"plain",
            "ERR [8160]Failed to read source files. Reason: s2: corrupt input. Only the following formats delimited text file (csv, tsv), parquet, sql are supported. Please provide the valid source file(s)",
            "[[Error 8160 Failed to read source files. Reason: s2: corrupt input. Only the following formats delimited text file (csv, tsv), parquet, sql are supported. Please provide the valid source file(s)]]",
        ),
        ("ex", "delete from t", b"", "", ""),
        (
            "ld",
            "load data local infile '/x.lz4' into table t ",
            b"plain",
            "ERR [1105]compression 2 doesn't have related storage compressType",
            "[[Error 1105 compression 2 doesn't have related storage compressType]]",
        ),
        ("ex", "delete from t", b"", "", ""),
    ], 1961);
}
