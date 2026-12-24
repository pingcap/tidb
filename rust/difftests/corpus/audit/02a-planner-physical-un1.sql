create table r1(a int, b int)
create table r2(a int, b int)
alter table r1 set hypo tiflash replica 1
alter table r2 set hypo tiflash replica 1
create table nh(a int, b int, key(a), key ab(b,a))
insert into nh values(null,1),(1,1),(2,2),(null,2),(0,3)
create table il(a int, b int, c int, d int, unique key abc(a,b,c))
create table pi(a int, b int, key pa(a) where b is not null)
create table pj(a int, b int, c int, key pa(a) where b = 1)
create table lk(id int primary key, a varchar(20), b int, unique key(a,b))
-- expect-diff: open audit finding
explain format='brief' select * from nh order by a is null, a limit 2
select a from nh order by a is null, a limit 3
select a from nh where b=1 order by a is null, a limit 3
-- expect-diff: open audit finding
explain format='brief' select a from nh use index(a) order by a is null, a
-- expect-diff: open audit finding
explain format='brief' select a from nh use index(a) order by case when a is null then 1 else 0 end, a
-- expect-diff: open audit finding
explain format='brief' select a from nh use index(a) order by a is null desc, a desc
-- expect-diff: open audit finding
explain format='vars' select * from nh where a=1
explain format='brief' select * from pi where not(isnull(b)) and a=1
explain format='brief' select * from pi where b is not null and a=1
explain format='brief' select * from pi where b>1 and a=1
explain format='brief' select * from pj where b=1 and a=1
set tidb_allow_mpp=1, tidb_enforce_mpp=1
set tidb_runtime_filter_mode='LOCAL'
-- expect-diff: open audit finding
explain format='brief' select count(*) from r1 join r2 on r1.a=r2.a
set tidb_runtime_filter_mode='OFF'
-- expect-diff: open audit finding
explain format='brief' select /*+ tiflash_lm_filter(r1, a) */ * from r1 where a=1 and b=2
-- expect-diff: open audit finding
show warnings
