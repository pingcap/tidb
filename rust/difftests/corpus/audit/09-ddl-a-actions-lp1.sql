create table t (id int, a int, b int, unique key ua(id,a)) partition by range(id) (partition p0 values less than (100), partition p1 values less than (200))
create table x (id int, a int, b int, unique key ua(id,a))
insert into t values (1,1,1),(101,101,1)
insert into x values (1,1,2),(2,2,2)
alter table t exchange partition p1 with table x without validation
select * from t order by id,b
alter table t remove partitioning
select * from t order by id,b
show create table t
alter table t partition by hash(id) partitions 3
select * from t order by id,b
show create table t
alter table t partition by range(a) (partition p0 values less than (100), partition p1 values less than (200)) update indexes (ua global)
select * from t order by id,b
alter table t reorganize partition p0,p1 into (partition p0 values less than (200))
select * from t order by id,b
insert into t values (50,50,1)
