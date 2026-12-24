drop table if exists sk, pi, ts1
create table sk (id int primary key, a int, b int, c int, key iab(a,b), key iba(b,a), key iac(a,c))
insert into sk values (1,1,1,1),(2,1,2,2),(3,1,3,3),(4,2,1,4),(5,2,2,5),(6,2,3,6),(7,3,1,7),(8,3,2,8),(9,null,2,9)
analyze table sk all columns
select /*+ skip_scan(sk, iab) */ a, min(b) from sk group by a order by a
-- expect-diff: open audit finding
show warnings
explain format='brief' select /*+ skip_scan(sk, iab) */ a, min(b) from sk group by a order by a
explain format='brief' select /*+ skip_scan(sk, iab) */ distinct a from sk
explain format='brief' select /*+ no_skip_scan() */ distinct a from sk
-- expect-diff: open audit finding
show warnings
explain format='brief' select /*+ no_skip_scan(sk) */ distinct a from sk
-- expect-diff: open audit finding
show warnings
select /*+ skip_scan(sk, nosuch) */ distinct a from sk order by a
-- expect-diff: open audit finding
show warnings
select /*+ skip_scan(sk, iab) no_skip_scan(sk) */ distinct a from sk order by a
-- expect-diff: open audit finding
show warnings
select /*+ skip_scan(sk, iab) */ distinct a from sk where b=1 order by a
-- expect-diff: open audit finding
show warnings
create table pi (id int primary key, a int, b int, s varchar(20), key pa(a) where a is not null, key ps(s(3)), key ib(b))
insert into pi values (1,1,1,'abcdef'),(2,2,2,'abcxyz'),(3,null,3,'zzzzz'),(4,4,4,'abcabc')
analyze table pi all columns
set tidb_enable_prepared_plan_cache=1
prepare p1 from 'select /*+ use_index_merge(pi, pa, ib) */ id from pi where a=? or b=? order by id'
set @x=1, @y=2
execute p1 using @x,@y
execute p1 using @x,@y
set @x=null, @y=3
execute p1 using @x,@y
set @x=4, @y=3
execute p1 using @x,@y
prepare p2 from 'select /*+ use_index_merge(pi, ps, ib) */ id from pi where s=? or b=? order by id'
set @x='abcdef', @y=2
execute p2 using @x,@y
execute p2 using @x,@y
set @x='abc', @y=3
execute p2 using @x,@y
create table ts1 (id int primary key, a int, key(a))
insert into ts1 values (1,3),(2,2),(3,1)
