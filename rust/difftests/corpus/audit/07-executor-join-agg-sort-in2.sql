drop table if exists t_outer, t_inner
create table t_outer (id int)
insert into t_outer values (1), (2), (3), (4)
create table t_inner (a blob, b int)
insert into t_inner values ('x', 1), ('y', 1), ('z', 1)
select count(*) from t_outer where (0, 1) in (select a, b from t_inner)
select id from t_outer where (0, 1) in (select a, b from t_inner) order by id
select id from t_outer where (id, 0) in (select b, a from t_inner) order by id
delete from t_inner
insert into t_inner values ('2', 2), ('02', 2)
select id from t_outer where (id, id) in (select a, b from t_inner) order by id
show warnings
create view v_in as select id from t_outer where (id, id) in (select a, b from t_inner)
show warnings
select id from v_in order by id
show warnings
drop view v_in
create table t_coll_outer (s varchar(10) collate utf8mb4_bin)
insert into t_coll_outer values ('a')
create table t_coll_inner (a blob, b varchar(10) collate utf8mb4_bin)
insert into t_coll_inner values ('x', 'A')
select s from t_coll_outer where (0, s) in (select a, b collate utf8mb4_general_ci from t_coll_inner)
drop table t_coll_outer, t_coll_inner
create table t_plan_outer (id int, y int)
create table t_plan_inner (pk int primary key, a blob, y int)
drop table t_plan_outer, t_plan_inner
create table t_coll_o (s varchar(10) collate utf8mb4_bin)
create table t_coll_i (b varchar(10) collate utf8mb4_bin)
create table t_coll_i2 (b varchar(10) collate utf8mb4_general_ci)
insert into t_coll_o values ('a')
insert into t_coll_i values ('A'), ('a')
insert into t_coll_i2 values ('A'), ('a')
select count(*) from t_coll_o where (1, s collate utf8mb4_general_ci) in (select 1, b from t_coll_i)
select count(*) from t_coll_o where (1, s) in (select 1, b from t_coll_i2)
drop table t_coll_o, t_coll_i, t_coll_i2
create table t_pad_o (s varchar(10)) charset utf8mb4 collate utf8mb4_0900_ai_ci
create table t_pad_i (s varchar(10)) charset utf8 collate utf8_unicode_ci
insert into t_pad_o values ('a'), ('a ')
insert into t_pad_i values ('a'), ('a ')
select concat('[', s, ']') from t_pad_o where s in (select s from t_pad_i)
drop table t_pad_o, t_pad_i
drop table if exists t_outer, t_inner
