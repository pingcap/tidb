create table t(id int, b int, d int, key ib(b), unique key ug(d) global) partition by range(id) (partition p0 values less than (100), partition p1 values less than (200), partition p2 values less than (300))
create table t2(id int, b int, d int, key ib(b), unique key ug(d,id)) partition by range(id) (partition p0 values less than (100), partition p1 values less than (200), partition p2 values less than (300))
create table x(id int, b int, d int, key ib(b), unique key ug(d,id))
insert into x values(101,1001,1),(102,1002,2),(103,1003,3),(104,1004,4),(105,1005,5)
insert into t2 values(1,1,11),(2,2,12),(3,3,13),(4,4,14),(5,5,15)
alter table t2 exchange partition p1 with table x
create table y(id int primary key, v int)
insert into y values(1,1),(2,2),(3,3)
begin
update t2 set b=b+1 where id in (1,101)
select b from t2 use index(ib) where b>0
rollback
begin
update t2 set b=0 where _tidb_rowid=1
select * from t2
rollback
begin
delete from t2 where _tidb_rowid=2
select * from t2
rollback
update t2, y set t2.b=t2.b+y.v where t2._tidb_rowid=y.id
select * from t2
update t2, y set t2.b=t2.b+100, y.v=y.v+1 where t2._tidb_rowid=y.id and y.id<3
select * from t2
select * from y
delete t2 from t2 join y on t2._tidb_rowid=y.id where y.id=1
select * from t2
delete t2,y from t2 join y on t2._tidb_rowid=y.id where y.id=2 and t2.id>100
select * from t2
select * from y
insert into t2 values(103,7,3) on duplicate key update b=777
insert into t2 values(3,7,13) on duplicate key update b=888
select * from t2
replace into t2 values(103,9,3)
select * from t2
update t2 set id=id+100 where id in (3,103)
select * from t2
admin check table t2
update t2 set id=id-100 where id between 200 and 300
update t2 set id=id+100 where id=4
select * from t2
admin check table t2
select /*+ use_index_merge(t2, ib, ug) */ * from t2 where b>0 or d>0
select /*+ use_index_merge(t2, ib, ug) */ id,b,d from t2 where b>0 and d>0 and id>0
select /*+ tidb_inlj(t2) */ * from y join t2 on y.v+1000=t2.b
begin
insert into t2 values(110,1,1)
update t2 set b=5 where id=110
delete from t2 where id=5
select * from t2 where b>0
select b from t2 use index(ib) where b>0
commit
admin check table t2
set tidb_partition_prune_mode='static'
select /*+ use_index_merge(t2, ib, ug) */ * from t2 where b>0 or d>0
update t2 set b=b+1 where b>0
select * from t2
delete from t2 where b>0 limit 1000
select count(*) from t2
admin check table t2
