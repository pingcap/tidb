create table t(id int primary key, a int, b varchar(10), key ia(a), unique key ub(b))
insert into t values(1,1,'a'),(2,2,'b'),(3,2,'c'),(4,null,null),(5,5,'e')
create table s(id int primary key, a int, b varchar(10) collate utf8mb4_general_ci, key ia(a), key ib(b))
insert into s values(1,1,'A'),(2,2,'B'),(3,3,'c'),(4,null,null)
select /*+ inl_merge_join(s) */ t.id,s.id from t join s on t.a=s.a
explain format='brief' select /*+ inl_merge_join(s) */ t.id,s.id from t join s on t.a=s.a
show warnings
select /*+ inl_hash_join(s) */ t.id,s.id from t left join s on t.a=s.a and s.id>1
select /*+ inl_join(s) */ t.id,s.id from t left join s on t.b=s.b
select /*+ inl_join(s) */ t.id,s.id from t left join s on t.id=s.id where t.a>1 for update
select t.id from t where exists(select 1 from s where s.a=t.a and s.b>t.b)
select t.id,(select max(id) from s where s.a>=t.a) from t
select * from t where a in (select a from s) for update
create temporary table tt(id int primary key, a int)
insert into tt values(1,1),(2,2)
select /*+ inl_join(tt) */ * from t join tt on t.id=tt.id
select /*+ inl_join(t) */ * from t join tt on t.id=tt.id
select /*+ inl_hash_join(tt) */ * from t left join tt on t.id=tt.id
create table ca(id int primary key, a int)
insert into ca values(1,1),(2,2)
alter table ca cache
select /*+ inl_join(ca) */ * from t join ca on t.id=ca.id
begin
insert into ca values(3,3)
select * from t join ca on t.id=ca.id where t.id<=>3 for update
commit
select * from t limit 0
select * from t order by id limit 2 offset 18446744073709551615
select * from t order by id limit 18446744073709551615 offset 3
select id from t union all select id from s union select 3 order by 1 limit 3
(select id from t for update) union all (select id from s)
select * from t where id=1 for update nowait
select * from t where id=1 for update wait 1
select * from t for update wait 0
select * from t for update of t
select * from t x join s y on x.id=y.id for update of x
select * from t x join s y on x.id=y.id for update of t
-- expect-diff: open audit finding
select * from t x join s y on x.id=y.id for share of y nowait
set tidb_enable_noop_functions=1
select * from t where id=1 for share
select * from t lock in share mode
select * from t for share wait 1
set transaction read only
select * from t for update
start transaction read only
update t set a=1
commit
