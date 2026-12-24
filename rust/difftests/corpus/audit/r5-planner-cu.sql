create table u(id int primary key, s varchar(20), k int, key(s), key(k))
create table w(id int primary key, s varchar(20) not null, k int, key(s))
create table pt(s varchar(20), v int) partition by list columns(s) (partition p0 values in ('abc','x'), partition p1 values in ('XY','y'))
insert into u values(1,'abc',1),(2,'XY',2),(3,null,3),(4,'q',4)
insert into w values(1,'abc',1),(2,'XY',2)
insert into pt values('abc',1),('XY',2)
select id,(select /*+ no_decorrelate() */ count(*) from w where w.s=convert(u.s using utf8mb4)) from u
select id,(select /*+ no_decorrelate() */ count(*) from w where convert(u.s using utf8mb4)=w.s and w.k=u.k) from u
select id,(select /*+ no_decorrelate() */ count(*) from w where convert(u.s using utf8mb4)='abc') from u
select id,(select /*+ no_decorrelate() */ count(*) from w where convert(concat(u.s,w.s) using utf8mb4)='abcabc') from u
select id,(select /*+ no_decorrelate() */ max(convert(u.s using gbk)) from w where w.id=1) from u
select id,(select count(*) from pt where pt.s=convert(u.s using utf8mb4)) from u
select u.id,w.id from u left join w on u.id=w.id where convert(w.s using gbk)='abc'
explain select u.id,w.id from u left join w on u.id=w.id where convert(w.s using gbk)='abc'
select u.id,w.id from u left join w on u.id=w.id where not (convert(w.s using gbk)<>'abc')
select u.id,w.id from u left join w on u.id=w.id where convert(w.s using gbk) is null
select id from u where s='abc' and convert(s using gbk)=k
select id from u where s='abc' and convert(s using gbk)='abc'
select convert(s using gbk) c,count(*) from u group by c having convert(c using utf8mb4)='abc'
select convert(s using gbk) c from u union all select s from w order by c
select sum(k) over (partition by convert(s using gbk)) from u
select id from u where id in (select id from w where convert(w.s using gbk)=convert(u.s using gbk))
prepare p from 'select id from u where s=convert(? using utf8mb4)'
set @a='abc'
execute p using @a
set @a='XY'
execute p using @a
execute p using @a
prepare p2 from 'select id,convert(? using gbk) from u where convert(? using gbk)=convert(s using gbk)'
execute p2 using @a,@a
set @a='abc'
execute p2 using @a,@a
prepare p3 from 'select /*+ no_decorrelate() */ id from u where exists (select 1 from w where w.s=convert(u.s using utf8mb4) and w.k=?)'
set @b=1
execute p3 using @b
update u set k=(select /*+ no_decorrelate() */ count(*) from w where w.s=convert(u.s using utf8mb4))
select * from u
create table g(a varchar(10), b varchar(10) as (convert(a using gbk)) virtual, c varchar(10) as (convert(a using latin1)) stored, key(b))
insert into g(a) values('abc'),('x')
select * from g where b='abc'
select * from g where convert(a using gbk)='abc'
explain select * from g where convert(a using gbk)='abc'
-- expect-diff: open audit finding
select default(s) from (select id, upper(s) c from u) d
select default(zz) from (select id, upper(s) c from u) d
-- expect-diff: open audit finding
select default(s) from (select s x from u) d
select default(x) from (select s x from u) d
-- expect-diff: open audit finding
create masking policy pa on w(s) as (cast(json_array(s) as char(20) array) is null) enable
-- expect-diff: open audit finding
select * from w
-- expect-diff: open audit finding
select cast(s as year),cast('abc' as year),cast(0 as year) from u
