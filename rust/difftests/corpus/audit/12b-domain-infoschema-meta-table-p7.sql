create table t(id int, b int, d int) partition by range(id) (partition p0 values less than (100), partition p1 values less than (200))
create table x(id int, b int, d int)
insert into x values(101,1001,1),(102,1002,2),(103,1003,3)
insert into t values(1,1,11),(2,2,12),(3,3,13)
alter table t exchange partition p1 with table x
create unique index gu on t(d) global
create table u(id int, v int, w int, unique key(id), unique key(w))
insert into u values(1,1,1),(2,2,2),(3,3,3)
update ignore t set d=11 where id=101
show warnings
update ignore t set d=1 where id=1
show warnings
update t set d=1 where id=1
select * from t
select * from t where d=1
select * from t where d in (1,11,12)
insert ignore into t values(5,5,1)
insert into t values(5,5,1) on duplicate key update b=b+7
select * from t
replace into t values(6,6,2)
select * from t
insert into t values(104,7,3) on duplicate key update id=4, b=9
select * from t
admin check table t
select /*+ use_index(t, gu) */ * from t where d>0
begin
select * from t where d=3 for update
update t set d=30 where d=3
select * from t where d=30
delete from t where d=11
select * from t
rollback
select /*+ use_index_merge(t, gu) */ * from t where d=1 or d=11 or d=3
create table c(a int, b int)
insert into c values(1,1),(2,2),(3,3)
select /*+ tidb_inlj(t) */ c.a,t.* from c join t on c.a=t.d
update t join c on t.d=c.a set t.b=c.a*1000, c.b=t.b
select * from t
select * from c
delete t from t join c on t.d=c.a
select * from t
admin check table t
