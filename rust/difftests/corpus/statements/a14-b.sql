create table u(a int,b int)
insert into u () values (10,1)
insert into u () select 11,1
replace into u () values (12,1),(13,2)
replace into u () select 14,1
insert into u () values (1,2),()
insert into u () values (),(1,2)
insert into u () values (),()
insert into u () values (1)
insert into u () (select 15,1)
insert into u () values (default,default)
insert into u values (),(1,2)
insert into u () set a=1
insert into u() select 1
~select * from u
select tidb_encode_sql_digest('select j->''$.a''')
select tidb_encode_sql_digest('select j->>''$.a'' from t where a->''$.b''=1')
select tidb_encode_sql_digest('select a @@ b')
select tidb_encode_sql_digest('select a @@')
select tidb_encode_sql_digest('select 1 /* abc')
select tidb_encode_sql_digest('select 1 /*')
select tidb_encode_sql_digest('select a @ b')
select tidb_encode_sql_digest('select @, @@, 1')
select tidb_encode_sql_digest('select /*+ hash_join(t) */ a->''$.a''')
select tidb_encode_sql_digest('select /*+ hash_join(t) a->''$.a''')
create table t(a int, b int, s varchar(20), j json, d datetime, key ia(a))
insert into t values (1,2,'x','{"a":1}','2020-01-01')
create session binding for select @@sql_mode from t using select /*+ use_index(t, ia) */ @@sql_mode from t
create session binding for select * from t where a=@@max_execution_time using select /*+ use_index(t, ia) */ * from t where a=@@max_execution_time
create session binding for select @@global.sql_mode from t using select /*+ use_index(t, ia) */ @@global.sql_mode from t
create session binding for update t set a=@@max_execution_time using update /*+ use_index(t, ia) */ t set a=@@max_execution_time
create session binding for select @@nosuchv from t using select /*+ use_index(t, ia) */ @@nosuchv from t
create session binding for select @@session.port from t using select /*+ use_index(t, ia) */ @@session.port from t
create session binding for select @@ndb_version from t using select /*+ use_index(t, ia) */ @@ndb_version from t
create session binding for select * from t where a=1 using select /*+ use_index(t, nosuch) */ * from t where a=1
create session binding for select * from t where a=1 using select /*+ use_index(nosuch, ia) */ * from t where a=1
create session binding for select extract(year from d), trim(s) from t where trim(s)='a' using select /*+ use_index(t, ia) */ extract(year from d), trim(s) from t where trim(s)='a'
create session binding for select cast('1a' as signed) from t using select /*+ use_index(t, ia) */ cast('1a' as signed) from t
create session binding for select * from t where a=1 using select /*+ foo(t) */ * from t where a=1
create global binding for select * from t where a=1 using select /*+ use_index(t, nosuch) */ * from t where a=1
select original_sql, bind_sql from mysql.bind_info where original_sql like '%zr%'
drop global binding for select * from t where a=1
show session bindings
create table p4(a int) partition by key() partitions 2
create table p5(a int, b int) partition by key() partitions 1
create table p6(a int, key(a)) partition by key() partitions 2
create table p7(a int, unique key(a)) partition by key() partitions 2
create table p8(a int not null, unique key(a)) partition by key() partitions 2
create table p9(a int) partition by key() (partition p0, partition p0)
create temporary table p10(a int) partition by key() partitions 2
create table p11(a int) partition by key() partitions 0
create table p12(a int) partition by key() partitions 9000
create table p13(a int, b int, primary key(b) nonclustered) partition by key() partitions 2
create global temporary table p10(a int) partition by key() partitions 2 on commit delete rows
create table p14(a int) partition by linear key() partitions 2
create table p15(a int) partition by key() partitions 2 as select 1 a
create table q1(d datetime) partition by hash(datediff(d,'2020-01-01')) partitions 2
show create table q1
create table q2(d datetime) partition by hash(datediff(d,_latin1'2020-01-01')) partitions 2
show create table q2
create table q3(d datetime) partition by range(datediff(d,'2020-01-01')) (partition p0 values less than (10))
show create table q3
create table q4 like q1
show create table q4
create table q5(d datetime)
alter table q5 partition by hash(datediff(d,'2020-01-01')) partitions 2
show create table q5
create table q6(s varchar(20)) partition by list columns(s) (partition p0 values in ('a'))
show create table q6
create table q7(s date) partition by range columns(s) (partition p0 values less than ('2020-01-01'))
show create table q7
create table q8(d datetime) partition by range(to_days(d)) (partition p0 values less than (to_days('2020-01-01')))
show create table q8
insert into q1 values ('2020-01-03'),('2020-01-04')
~select * from q1
select * from q1 where d='2020-01-03'
select partition_name, partition_method, partition_expression, partition_description from information_schema.partitions where table_schema='zr' and table_name like 'q%' order by table_name, partition_name
create view v27 as select a as '' from t
show create view v27
create view v25 as select a, 1 from t
select `1 as ''` from v25
create view v26 as select 1 as '' from t
show create view v26
create view w3 as select a as '', b as '' from t
select x.* from (select a '', b '' from t) x
select a as '' from t order by ``
select a as '' from t group by ``
select a as '' from t having ``=1
select a '' from t union select 2
select a as `` from t
select a `` from t
select * from t as ``
select * from t ``
select `t`.a from t as `` 
select a from (select 1 a) ``
select a from (select 1 a) as ``
select a '' '' from t
select a "" from t
delete `` from t as ``
create session binding for select Trim(both 'a' from s) from t using select /*+ use_index(t, ia) */ Trim(both 'a' from s) from t
create session binding for select tRim(s), TRIM(leading from s) from t using select /*+ use_index(t, ia) */ tRim(s), TRIM(leading from s) from t
create session binding for select j->'$.a', j->>'$.a' from t using select /*+ use_index(t, ia) */ j->'$.a', j->>'$.a' from t
create session binding for select not a from t using select /*+ use_index(t, ia) */ not a, Not a, !a, NOT a from t
create session binding for select ExTract(year from d) from t using select /*+ use_index(t, ia) */ ExTract(year from d) from t
create session binding for select convert(s using utf8) from t using select /*+ use_index(t, ia) */ convert(s using utf8) from t
create session binding for select ConVert(s, char) from t using select /*+ use_index(t, ia) */ ConVert(s, char) from t
create session binding for select position('a' in s) from t using select /*+ use_index(t, ia) */ position('a' in s) from t
create session binding for select timestampdiff(day, d, d) from t using select /*+ use_index(t, ia) */ timestampdiff(day, d, d) from t
create session binding for select timestampadd(day, 1, d) from t using select /*+ use_index(t, ia) */ timestampadd(day, 1, d) from t
create session binding for select get_format(date, 'USA') from t using select /*+ use_index(t, ia) */ get_format(date, 'USA') from t
create session binding for select char(65), char(65 using utf8) from t using select /*+ use_index(t, ia) */ char(65), char(65 using utf8) from t
create session binding for select weight_string(s as char(3)) from t using select /*+ use_index(t, ia) */ weight_string(s as char(3)) from t
create session binding for select date_add(d, interval 1 day), adddate(d, 1), d + interval 1 day from t using select /*+ use_index(t, ia) */ date_add(d, interval 1 day), adddate(d, 1), d + interval 1 day from t
create session binding for select * from t where not exists (select 1 from t) and a in (1) using select /*+ use_index(t, ia) */ * from t where not exists (select 1 from t) and a in (1)
create session binding for select interval(1,2,3), if(a,1,2), ifnull(a,1), left(s,1), mod(a,2), database(), user(), utc_date(), now(), insert(s,1,1,'a'), 1 member of (j) from t using select /*+ use_index(t, ia) */ interval(1,2,3), if(a,1,2), ifnull(a,1), left(s,1), mod(a,2), database(), user(), utc_date(), now(), insert(s,1,1,'a'), 1 member of (j) from t
create session binding for select binary s, case a when 1 then 2 else 3 end, s like 'a' escape 'b', s regexp 'a' from t using select /*+ use_index(t, ia) */ binary s, case a when 1 then 2 else 3 end, s like 'a' escape 'b', s regexp 'a' from t
create session binding for select a div 2, a mod 2, a xor 1, a and 1, a or 1, a || 1, a && 1, - a, ~a from t using select /*+ use_index(t, ia) */ a div 2, a mod 2, a xor 1, a and 1, a or 1, a || 1, a && 1, - a, ~a from t
show session bindings
create view vt as select Trim(both 'a' from s) x, j->'$.a' y, not a z, convert(s using utf8) w from t
show create view vt
alter table t convert to character set utf8 collate utf8mb4_bin
alter table t convert to character set utf8mb4 collate UTF8MB4_general_ci
alter table t character set utf8 collate utf8mb4_bin
alter database zr character set utf8 collate utf8mb4_bin
alter table t collate UTF8MB4_bin
show create table t
select @@`global.sql_mode` = @@global.sql_mode
select @@`session.sql_mode` = @@sql_mode
select @@`local.sql_mode` = @@sql_mode
select @@`instance.tidb_general_log`
select @@`global`.`sql_mode` = @@global.sql_mode
select @@global.`sql_mode` = @@global.sql_mode
select @@`sql_mode` = @@sql_mode
select @@`nosuch.sql_mode`
select @@nosuch.sql_mode
set @@`global.max_execution_time`=0
set @@`session.max_execution_time`=7
select @@max_execution_time
set @@`local.max_execution_time`=8
select @@max_execution_time
set @@`max_execution_time`=0
set @@`instance.tidb_general_log`=0
set @@global.`max_execution_time`=0
select @@'sql_mode'
select @'a.b', @`a.b`
select @@`GLOBAL.SQL_MODE` = @@global.sql_mode
select @@`global.`
select @@global.
select 1 @@
select X'4g'
select x'4 '
select x'4'
select 0x4g
select X'4
select x'zz'
select b'12'
select B'1
select 0x
select x'
select x'1' from t
create table a1(a bigint primary key auto_random(3))
create table a2(a bigint primary key auto_random)
create table a3(a bigint unsigned primary key auto_random(3,40))
create table a4(a bigint primary key auto_random(15,32))
create table if not exists a1(a bigint primary key auto_random(3))
create table a5 like a1
create temporary table a6(a bigint primary key auto_random(3))
create table a7(a bigint primary key auto_random(3), key(a)) partition by hash(a) partitions 2
alter table a1 modify a bigint auto_random(4)
create table a8(a bigint primary key auto_random(3)) shard_row_id_bits=3
prepare p from 'start transaction read only as of timestamp ?'
prepare p from 'create table t9 (a int default ?)'
prepare p from 'start transaction'
prepare p from 'show tables'
prepare p from 'select * from t as of timestamp ?'
select version_with_update()
select VERSION_WITH_UPDATE(1)
select version_with_update from t
select charset(version_with_update()), collation(version_with_update()), coercibility(version_with_update())
select b.a from (select version_with_update() a) b where a=version_with_update()
show builtins
create table vw(a varchar(80) as (version_with_update()))
create table vw(a varchar(80), check (a=version_with_update()))
create table vw(a varchar(80), check (a=version()))
create table vw(a varchar(80) default (version_with_update()))
prepare p from 'select version_with_update()'
execute p
execute p
select @@last_plan_from_cache
