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

//! What one EXECUTE makes of its parameter values: the datum a binary
//! parameter binds, the constant an `IN` list compares, the key a cached
//! point plan is rebuilt with, and the tables a cached plan stands for.
//! Every expected value is Go's.

use super::sql_kit::*;
use super::*;
use tidb_param::PreparedValue;

/// Executes `sql` through the binary protocol: its rows, or its error.
fn binary(tk: &mut Session, sql: &str, values: &[PreparedValue]) -> Result<Vec<Vec<String>>, String> {
    let statement = tk.node_conn().prepare_general(sql).unwrap();
    match tk.node_conn().execute_prepared_output(&statement, values) {
        Ok(crate::StmtOutput::Rows { rows, .. }) => Ok(displayed(rows)),
        Ok(_) => Ok(Vec::new()),
        Err(error) => Err(error.to_string()),
    }
}

/// `SHOW WARNINGS` without the reason the plan was not cached.
fn value_warnings(tk: &mut Session) -> Vec<Vec<String>> {
    let mut warnings = q(tk, "show warnings");
    warnings.retain(|row| !row[2].starts_with("skip prepared plan-cache"));
    warnings
}

fn datetime(text: &str) -> PreparedValue {
    PreparedValue::Datetime(text.to_owned())
}

fn time(text: &str) -> PreparedValue {
    PreparedValue::Duration { text: text.to_owned(), fsp: 0 }
}

fn date(text: &str) -> PreparedValue {
    PreparedValue::Date(text.to_owned())
}

/// Go `ExecBinaryParam`: a DATE, DATETIME or TIME parameter binds a typed
/// time, not the text the packet renders to.
#[test]
fn binary_time_parameters_bind_typed_values() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 820);
    let noon = "2020-01-02 03:04:05";
    for (sql, value, expected) in [
        ("select ?+0", datetime(noon), "20200102030405"),
        ("select ? = 20200102030405", datetime(noon), "1"),
        ("select ? div 1", datetime(noon), "20200102030405"),
        ("select ?+0", date("2020-01-02"), "20200102"),
        ("select ?", date("2020-01-02 03:04:05"), "2020-01-02"),
        ("select ?+0", time("0 10:11:12"), "101112"),
        ("select ?", time("-3 10:11:12"), "-82:11:12"),
        ("select ?", datetime("2020-01-02"), "2020-01-02 00:00:00"),
        ("select ?", datetime("2020-01-02 03:04:05.123456"), "2020-01-02 03:04:05.123456"),
        ("select ?", PreparedValue::Duration { text: "0 10:11:12.500000".to_owned(), fsp: 6 }, "10:11:12.500000"),
    ] {
        assert_eq!(binary(&mut tk, sql, &[value.clone()]).unwrap(), [[expected]], "{sql} {value:?}");
        assert_eq!(value_warnings(&mut tk), Vec::<Vec<String>>::new(), "{sql} {value:?}");
    }

    exec_all(&mut tk, &["create table tv(id int, v varchar(30), d double, b bigint)", "insert into tv(id,v) values (1,'10:11:12')"]);
    assert_eq!(binary(&mut tk, "select id from tv where v=?", &[time("0 10:11:12")]).unwrap(), [["1"]]);
    binary(&mut tk, "insert into tv values (2,?,?,?)", &[time("0 10:11:12"), datetime(noon), datetime(noon)]).unwrap();
    binary(&mut tk, "insert into tv(id,v) values (3,?)", &[datetime("2020-01-02")]).unwrap();
    assert_eq!(
        q(&mut tk, "select v,d,b from tv where id=2"),
        [["10:11:12", "20200102030405", "20200102030405"]]
    );
    assert_eq!(q(&mut tk, "select v from tv where id=3"), [["2020-01-02 00:00:00"]]);

    // A value that is no date fails a strict write and warns in a read.
    for (bad, named) in [("2020-02-30", "2020-2-30"), ("2020-13-02", "2020-13-2")] {
        let error = binary(&mut tk, "insert into tv(id,v) values (4,?)", &[date(bad)]).unwrap_err();
        assert!(error.contains(&format!("Incorrect datetime value: '{named}'")), "{error}");
        assert_eq!(binary(&mut tk, "select ?", &[date(bad)]).unwrap(), [["0000-00-00"]]);
        assert_eq!(
            value_warnings(&mut tk),
            [["Warning", "1292", &format!("Incorrect datetime value: '{named}'")]]
        );
    }
    assert_eq!(q(&mut tk, "select count(*) from tv where id=4"), [["0"]]);
    // The session goes on after the refused value.
    assert_eq!(binary(&mut tk, "select ?", &[time("0 00:00:01")]).unwrap(), [["00:00:01"]]);
}

/// An integer column's `IN` list keeps each DECIMAL or DOUBLE parameter's
/// value, whichever parameter turned the plan cache off first.
#[test]
fn in_list_keeps_every_non_integer_parameter() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 821);
    exec_all(&mut tk, &[
        "create table h(a int, b int, key(b))",
        "insert into h values (1,0),(1,1),(1,2),(1,3)",
        "set @d=1.0, @z=3.0, @e=1e0, @f=3e0, @n=1.5",
    ]);
    for (sql, using, expected) in [
        ("select b from h where b in (?,?) order by b", "@d,@z", &["1", "3"][..]),
        ("select b from h ignore index(b) where b in (?,?) order by b", "@d,@z", &["1", "3"]),
        ("select b from h where b in (?,?) order by b", "@e,@f", &["1", "3"]),
        ("select b from h where b in (?,?) order by b", "@d,@n", &["1"]),
        ("select b from h where b not in (?,?) order by b", "@d,@z", &["0", "2"]),
        ("select b from h where a=? and b in (?,2) order by b", "@d,@z", &["2", "3"]),
    ] {
        rows(&mut tk, &format!("prepare p from '{sql}'"));
        for _ in 0..2 {
            let read: Vec<String> = q(&mut tk, &format!("execute p using {using}")).concat();
            assert_eq!(read, expected, "{sql} {using}");
        }
    }
    rows(&mut tk, "prepare p from 'delete from h where b in (?,?)'");
    rows(&mut tk, "execute p using @d,@z");
    assert_eq!(q(&mut tk, "select b from h order by b"), [["0"], ["2"]]);
}

/// Go `convertConstant2Datum` converts a cached point plan's parameter under
/// the statement's own type context: a strict UPDATE or DELETE refuses the
/// text a SELECT only warns about, so no other row is written.
#[test]
fn cached_point_write_refuses_a_truncated_key() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 822);
    exec_all(&mut tk, &[
        "create table k(a int primary key, b int, u bigint unsigned unique)",
        "insert into k values (0,1,0),(1,1,1),(2,2,2),(3,3,3)",
        "set @a='7', @b='a', @c='99999999999', @d='1.5', @e='1', @x='1x'",
        "prepare s from 'delete from k where a=?'",
        "prepare u from 'update k set b=77 where a=?'",
        "prepare v from 'update k set b=88 where a in (?,2)'",
        "prepare w from 'update k set b=99 where u=?'",
        "prepare g from 'select a from k where a=?'",
    ]);
    let skipped = "skip plan-cache: plan rebuild failed, ";
    for name in ["s", "u", "v", "w"] {
        exec_all(&mut tk, &[&format!("execute {name} using @a"), &format!("execute {name} using @a")]);
        for (value, text) in [("@b", "a"), ("@x", "1x")] {
            let refused = error(&mut tk, &format!("execute {name} using {value}"));
            assert_eq!(
                (refused.code, refused.message),
                (1292, format!("Truncated incorrect DOUBLE value: '{text}'")),
                "{name} {text}"
            );
        }
    }
    let error_text = "Truncated incorrect DOUBLE value: 'a'";
    error(&mut tk, "execute s using @b");
    assert_eq!(
        q(&mut tk, "show warnings"),
        [
            ["Warning", "1105", &format!("{skipped}[types:1292]{error_text}")],
            ["Warning", "1105", "skip prepared plan-cache: 'a' may be converted to INT"],
            ["Error", "1292", error_text],
        ]
    );
    for (value, reason, skip) in [
        (
            "@d",
            "Convert constant to datum is failed, because the constant has changed after the covert",
            "'1.5' may be converted to INT",
        ),
    ] {
        rows(&mut tk, &format!("execute s using {value}"));
        assert_eq!(
            q(&mut tk, "show warnings"),
            [
                ["Warning", "1105", &format!("{skipped}{reason}")],
                ["Warning", "1105", &format!("skip prepared plan-cache: {skip}")],
            ]
        );
    }
    assert_eq!(q(&mut tk, "select a,b from k order by a"), [["0", "1"], ["1", "1"], ["2", "88"], ["3", "3"]]);

    // The SELECT goes on using its cached plan.
    for _ in 0..2 {
        assert_eq!(q(&mut tk, "execute g using @e"), [["1"]]);
    }
    for _ in 0..2 {
        assert_eq!(q(&mut tk, "execute g using @b"), [["0"]]);
    }
    rows(&mut tk, "execute g using @b");
    assert_eq!(q(&mut tk, "select @@last_plan_from_cache"), [["1"]]);
}

/// Go `planCachePreprocess` resolves the statement's tables in the session's
/// own schema, so a LOCAL temporary table created after PREPARE hides the
/// permanent one from a cached plan, and dropping it brings the plan back.
#[test]
fn cached_plan_gives_way_to_a_local_temporary_table() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 823);
    exec_all(&mut tk, &[
        "create table t(a int primary key, b int)",
        "insert into t values (1,1),(2,2),(3,3)",
        "prepare s from 'select * from t where a>?'",
        "prepare g from 'select * from t where a=?'",
        "prepare u from 'update t set b=b+? where a=?'",
        "prepare d from 'delete from t where a=?'",
        "set @a=0, @b=1, @m=9",
    ]);
    for _ in 0..2 {
        exec_all(&mut tk, &["execute s using @a", "execute g using @b", "execute u using @b,@m", "execute d using @m"]);
    }
    exec_all(&mut tk, &["create temporary table t(a int primary key, b int)", "insert into t values (1,100),(2,200)"]);
    rows(&mut tk, "execute u using @b,@b");
    assert_eq!(q(&mut tk, "select row_count()"), [["1"]]);
    assert_eq!(q(&mut tk, "execute s using @a"), [["1", "101"], ["2", "200"]]);
    assert_eq!(q(&mut tk, "select @@last_plan_from_cache"), [["0"]]);
    assert_eq!(q(&mut tk, "execute g using @b"), [["1", "101"]]);
    rows(&mut tk, "execute d using @b");
    assert_eq!(q(&mut tk, "select * from t"), [["2", "200"]]);
    assert_eq!(binary(&mut tk, "select b from t where a=?", &[PreparedValue::SignedLongLong(2)]).unwrap(), [["200"]]);
    rows(&mut tk, "drop temporary table t");
    assert_eq!(q(&mut tk, "execute s using @a"), [["1", "1"], ["2", "2"], ["3", "3"]]);
    assert_eq!(q(&mut tk, "select @@last_plan_from_cache"), [["1"]]);

    // The same for plain statements under the non-prepared plan cache.
    exec_all(&mut tk, &[
        "set tidb_enable_non_prepared_plan_cache=1",
        "create table k2(a int primary key, b int)",
        "insert into k2 values (7,7),(8,8)",
        "select * from k2 where a=7",
        "select * from k2 where a=7",
        "select * from k2 where a>7",
        "select * from k2 where a>7",
        "update k2 set b=9 where a=7",
        "update k2 set b=10 where a=7",
        "create temporary table k2(a int primary key, b int)",
        "insert into k2 values (7,70)",
    ]);
    assert_eq!(q(&mut tk, "select * from k2 where a=7"), [["7", "70"]]);
    assert!(q(&mut tk, "select * from k2 where a>7").is_empty());
    rows(&mut tk, "update k2 set b=8 where a=7");
    assert_eq!(q(&mut tk, "select * from k2"), [["7", "8"]]);
    rows(&mut tk, "drop temporary table k2");
    assert_eq!(q(&mut tk, "select * from k2"), [["7", "10"], ["8", "8"]]);
}

/// Go's typed `Constant.EvalString` and its kin read a deferred value as it
/// is; only the generic `Constant.Eval`, which `INSERT ... VALUES` uses,
/// converts it to the type PREPARE inferred.
#[test]
fn functions_read_a_deferred_argument_as_it_is() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 824);
    exec_all(&mut tk, &["set @c='abc', @three=3, @one=1", "set @j='{\"a\":1}'"]);
    for (sql, using, expected) in [
        ("select uncompress(compress(?)), length(compress(?))", "@c,@c", &["abc", "20"][..]),
        (
            "select least(?,1.50), if(1,?,1.5)",
            "@three,@three",
            &["1.50", "3.0"],
        ),
        (
            "select json_type(json_extract(?, \"$.a\")), hex(aes_encrypt(?,?)), interval(?,1,2.5)",
            "@j,@c,@c,@three",
            &["INTEGER", "B24895F59EB0FE2EB70D5909E955C569", "2"],
        ),
    ] {
        rows(&mut tk, &format!("prepare p from '{sql}'"));
        for _ in 0..2 {
            assert_eq!(q(&mut tk, &format!("execute p using {using}")), [expected], "{sql}");
        }
    }
    exec_all(&mut tk, &[
        "create table z(id int, b varbinary(100))",
        "insert into z values (1,null)",
        "prepare p from 'update z set b=compress(?) where id=?'",
        "prepare i from 'insert into z values (3,compress(?))'",
    ]);
    // The parameter's result is longer than the length Go infers for it.
    assert_eq!(error(&mut tk, "execute p using @c,@one").code, 1406);
    assert_eq!(error(&mut tk, "execute i using @c").code, 1406);
    assert_eq!(q(&mut tk, "select id,length(b) from z"), [["1", "NULL"]]);
}

/// Go evaluates a `USING @v` entry as `getvar`, which reads every value but
/// an integer, real, decimal or datetime as text.
#[test]
fn execute_binds_what_a_user_variable_reads_as() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 825);
    exec_all(&mut tk, &[
        "create table r(id int primary key, i int, s varchar(40), e enum('a','b'), st set('x','y'), f float, bt bit(8), t time)",
        "insert into r values (1,1,'q','b','x,y',1.5,x'31','10:11:12')",
        "set @d=date'2024-01-02', @t=cast('10:11:12' as time), @j=cast('{\"a\":1}' as json), @x=x'31'",
    ]);
    q(&mut tk, "select @e:=e, @s:=st, @f:=f, @b:=bt from r");
    for (sql, using, expected) in [
        ("select ?", "@d", "2024-01-02"),
        ("select ?", "@t", "10:11:12"),
        ("select ?", "@j", "{\"a\": 1}"),
        ("select ?", "@x", "1"),
        ("select ?", "@e", "b"),
        ("select ?", "@s", "x,y"),
        ("select ?", "@f", "1.5"),
        ("select ?", "@b", "0"),
        ("select ?", "@unset", "NULL"),
        ("select ?+0", "@d", "20240102"),
        ("select ?+0", "@t", "10"),
        ("select ?+0", "@x", "49"),
        ("select ?+0", "@s", "0"),
        ("select ?+0", "@b", "0"),
        ("select id from r where e=?", "@e", "1"),
        ("select id from r where st=?", "@s", "1"),
        ("select id from r where t=?", "@t", "1"),
    ] {
        rows(&mut tk, &format!("prepare s from '{sql}'"));
        for _ in 0..2 {
            assert_eq!(q(&mut tk, &format!("execute s using {using}")), [[expected]], "{sql} {using}");
        }
    }
    rows(&mut tk, "prepare u from 'update r set i=?+0 where id=1'");
    let refused = error(&mut tk, "execute u using @e");
    assert_eq!((refused.code, refused.message.as_str()), (1292, "Truncated incorrect DOUBLE value: 'b'"));
    rows(&mut tk, "execute u using @x");
    assert_eq!(q(&mut tk, "select i from r"), [["49"]]);
    exec_all(&mut tk, &["prepare z from 'set @z=?'", "execute z using @t"]);
    assert_eq!(q(&mut tk, "select @z, @z+0"), [["10:11:12", "10"]]);
}

/// Go `ResetContextOfStmt` looks through an EXECUTE, so `ROW_COUNT()` counts
/// what the prepared write changed.
#[test]
fn row_count_after_execute_counts_the_prepared_write() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 826);
    exec_all(&mut tk, &[
        "create table t(id int primary key, a int)",
        "prepare i from 'insert into t values (1,1),(2,2),(20,20),(21,21),(22,22)'",
        "prepare u from 'update t set a=a+1 where id<3'",
        "prepare d from 'delete from t where id>=20'",
        "prepare s from 'select * from t'",
        "prepare v from 'set @a=1'",
    ]);
    for (name, expected) in [("i", "5"), ("u", "2"), ("d", "3"), ("d", "0"), ("s", "-1"), ("v", "0")] {
        rows(&mut tk, &format!("execute {name}"));
        assert_eq!(q(&mut tk, "select row_count()"), [[expected]], "{name}");
    }
}
