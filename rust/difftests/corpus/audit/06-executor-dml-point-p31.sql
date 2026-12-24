create table t(a int primary key, b int, c varchar(10), g int as (b+1), h int as (b+2) stored)
insert into t(a,b,c) values(3,3,'c'),(1,1,'a'),(2,2,'b')
begin
insert into t(a,b,c) values(-5,3,'c')
update t set b=100 where a=1
rollback
select * from t tablesample system(10)
select * from t tablesample bernoulli(10 percent)
select * from t tablesample ()
create table p(a int, b int, key(b)) partition by range(a)(partition p0 values less than(10),partition p1 values less than(20))
insert into p values(1,1),(15,2),(3,4)
create view v as select * from t
create temporary table tt(a int)
create global temporary table gt(a int) on commit delete rows
alter table t add column z int default 7
create table cl(a varchar(10), b int, primary key(a) clustered)
insert into cl values('b',1),('a',2)
create table s(a int primary key)
split table s between (0) and (100) regions 4
insert into s values(1),(30),(31),(60),(99)
insert into t(a,b) select a+100,a from s tablesample regions()
select count(*) from t
delete from t where a in (select a from t tablesample regions())
update t tablesample regions() set b=1
analyze table t
