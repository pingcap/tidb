create table t(id int, b int, d int, unique key ug(d,id)) partition by range(id) (partition p0 values less than (100), partition p1 values less than (200))
create table x(id int, b int, d int, unique key ug(d,id))
insert into x values(101,1001,1),(102,1002,2),(103,1003,3)
insert into t values(1,1,11),(2,2,12),(3,3,13)
alter table t exchange partition p1 with table x
insert into t values(101,7,1) on duplicate key update b=777
select * from t
replace into t values(102,9,2)
select * from t
insert ignore into t values(103,9,3) on duplicate key update id=id+0,b=b+1
select * from t
admin check table t
