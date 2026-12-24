set @@session.cte_max_recursion_depth=100000
create table p(a int,b varchar(10) collate utf8mb4_general_ci,c decimal(10,2),d double,e datetime,key(a),key(b,a))
insert into p with recursive r(n) as (select 1 union all select n+1 from r where n<90) select if(n%17=0,null,n%61),if(n%13=0,null,concat(if(n%2,'x','X'),n%37)),n%101/4,n%53/8,date_add('2020-01-01',interval n%97 hour) from r
create table q like p
insert into q select * from p where a%3=0 or a is null
set @@session.tidb_enable_parallel_apply=0
select count(*),sum(x),sum(p.a) from (select a,c,(select /*+ no_decorrelate() */ sum(d) from q where q.a=p.a and q.c<p.c) x from p) p
select count(*),sum(a) from p where c <= any (select /*+ no_decorrelate() */ c from q where q.a=p.a and q.d>p.d)
select count(*),sum(x),sum(p.a) from (select a,c,(select /*+ no_decorrelate() */ count(*) from q where q.a=p.a and q.c<p.c) x from p) p
select count(*),sum(a) from p where c > any (select /*+ no_decorrelate() */ c from q where q.a=p.a and q.d<p.d)
set @@session.tidb_executor_concurrency=1
select count(*),sum(x),sum(p.a) from (select a,c,(select /*+ no_decorrelate() */ max(c) from q where q.a=p.a and q.c>=p.c) x from p) p
select count(*),sum(a) from p where c > all (select /*+ no_decorrelate() */ c from q where q.a=p.a and q.d>p.d)
select count(*),sum(x),sum(p.a) from (select a,c,(select /*+ no_decorrelate() */ max(c) from q where q.a=p.a and q.c<p.c) x from p) p
set @@session.tidb_executor_concurrency=4
select count(*),sum(a) from p where c = all (select /*+ no_decorrelate() */ c from q where q.a=p.a and q.d>p.d)
select count(*),sum(x),sum(p.a) from (select a,c,(select /*+ no_decorrelate() */ sum(d) from q where q.a=p.a and q.c>=p.c) x from p) p
set @@session.tidb_executor_concurrency=4
select count(*),sum(a) from p where c = any (select /*+ no_decorrelate() */ c from q where q.a=p.a and q.d<p.d)
set @@session.tidb_enable_parallel_apply=1
set @@session.tidb_executor_concurrency=1
select count(*),sum(a) from p where c > any (select /*+ no_decorrelate() */ c from q where q.a=p.a and q.d>p.d)
select count(*),sum(a) from p where c <= any (select /*+ no_decorrelate() */ c from q where q.a=p.a and q.d<p.d)
select count(*),sum(x),sum(p.a) from (select a,c,(select /*+ no_decorrelate() */ count(*) from q where q.a=p.a and q.c>=p.c) x from p) p
set @@session.tidb_enable_parallel_apply=0
select count(*),sum(a) from p where c = all (select /*+ no_decorrelate() */ c from q where q.a=p.a and q.d<p.d)
set @@session.tidb_executor_concurrency=4
select count(*),sum(a) from p where c = any (select /*+ no_decorrelate() */ c from q where q.a=p.a and q.d>p.d)
set @@session.tidb_executor_concurrency=8
select count(*),sum(a) from p where c <= all (select /*+ no_decorrelate() */ c from q where q.a=p.a and q.d>p.d)
set @@session.tidb_enable_parallel_apply=1
set @@session.tidb_executor_concurrency=8
set @@session.tidb_executor_concurrency=1
set @@session.tidb_executor_concurrency=8
set @@session.tidb_enable_parallel_apply=0
select count(*),sum(a) from p where c > all (select /*+ no_decorrelate() */ c from q where q.a=p.a and q.d<p.d)
set @@session.tidb_executor_concurrency=2
set @@session.tidb_enable_parallel_apply=0
set @@session.tidb_executor_concurrency=8
set @@session.tidb_executor_concurrency=1
set @@session.tidb_enable_parallel_apply=0
set @@session.tidb_executor_concurrency=4
set @@session.tidb_enable_parallel_apply=1
set @@session.tidb_enable_parallel_apply=0
set @@session.tidb_executor_concurrency=1
set @@session.tidb_executor_concurrency=8
set @@session.tidb_enable_parallel_apply=1
set @@session.tidb_executor_concurrency=4
set @@session.tidb_executor_concurrency=4
set @@session.tidb_executor_concurrency=8
set @@session.tidb_executor_concurrency=8
set @@session.tidb_executor_concurrency=1
select count(*),sum(a) from p where c <= all (select /*+ no_decorrelate() */ c from q where q.a=p.a and q.d<p.d)
set @@session.tidb_executor_concurrency=2
set @@session.tidb_executor_concurrency=1
set @@session.tidb_executor_concurrency=4
set @@session.tidb_enable_parallel_apply=1
set @@session.tidb_executor_concurrency=4
set @@session.tidb_enable_parallel_apply=0
set @@session.tidb_executor_concurrency=4
set @@session.tidb_enable_parallel_apply=0
set @@session.tidb_executor_concurrency=4
set @@session.tidb_executor_concurrency=8
set @@session.tidb_enable_parallel_apply=1
set @@session.tidb_executor_concurrency=2
