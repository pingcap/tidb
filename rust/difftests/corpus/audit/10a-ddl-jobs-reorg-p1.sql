create table t(a int,b int) partition by hash(a) partitions 2
create table t2(a int,b int)
insert into t values(1,5)
insert into t2 values(2,5)
alter table t exchange partition p0 with table t2
alter table t add unique index ub(b) global
admin check table t
select * from t use index(ub) where b=5
create table e(a int, b int, c int, d int, key ke((a+1)))
insert into e values(1,1,1,1),(2,2,2,2),(3,3,null,3)
alter table e add column f int default 7
-- expect-diff: open audit finding
alter table e add index pf(d) where f is not null
alter table e drop index ke
insert into e values(4,4,4,4,4),(5,5,5,5,null)
update e set f=null where a=1
update e set f=9 where a=5
admin check table e
select /*+ use_index(e,pf) */ a,d,f from e where f is not null and d>0
-- expect-diff: open audit finding
explain format='brief' select /*+ use_index(e,pf) */ a,d,f from e where f is not null and d>0
-- expect-diff: open audit finding
explain format='brief' select a,d,f from e where f is not null and d=3
create table e2(a int, b int, c timestamp null, d int)
insert into e2 values(1,1,now(),1)
create table p(a int, b int)
insert into p values(1,1),(2,2),(3,null),(4,4),(5,null)
-- expect-diff: open audit finding
alter table p add index pi(b) where b is not null
alter table p add unique index ui(b)
alter table p add index ii(a),add index jj(a,b)
-- expect-diff: open audit finding
select job_type,schema_state,row_count,state from information_schema.ddl_jobs where table_name='p' and db_name=database()
