create table t(g varchar(10) charset gbk,k varchar(10), a varchar(10) charset ascii, i int, e enum('a','b') charset gbk, j json, key(g))
insert into t values('a','a','a',1,'a','"a"')
-- expect-diff: open audit finding
select x=g, concat(x,g), x<g, x like g from (select 'a' x, g from t) s
-- expect-diff: open audit finding
select * from t join (select 'a' x) s on s.x=t.g
-- expect-diff: open audit finding
select * from t where g in (select 'a')
select * from t where g = (select 'a')
select * from t where 'a' in (select g from t)
-- expect-diff: open audit finding
select * from (select 'a' x) s where x in (select g from t)
select * from t where g in (select a from t)
select * from t where g = (select a from t)
-- expect-diff: open audit finding
select * from t where g >all (select 'a')
select * from t where g in (select 'a' union select 'b')
-- expect-diff: open audit finding
with c as (select 'a' x) select * from c join t on c.x=t.g
select max(x)=g from (select 'a' x, g from t) s group by g
-- expect-diff: open audit finding
select x, group_concat(x,g) from (select distinct 'a' x, g from t) s group by x
select first_value(x) over ()=g from (select 'a' x, g from t) s
select concat(i,'')=g from t
select * from t where g=concat(i) or g=e or g=j
-- expect-diff: open audit finding
select x=g from (select concat(i) x, g from t) s
-- expect-diff: open audit finding
select x=g from (select upper('a') x, g from t) s
select x=g from (select user() x, g from t) s
select x=g from (select cast('a' as char) x, g from t) s
-- expect-diff: open audit finding
select x=g from (select hex(i) x, g from t) s
create view v as select 'a' x, g, a, concat(i) c from t
select * from v where x=g
select * from v where c=g
select * from v where a=g
-- expect-diff: open audit finding
insert into t(g) select 'x' union select g from t
-- expect-diff: open audit finding
select * from t t1 natural join (select 'a' g) t2
-- expect-diff: open audit finding
select * from t t1 left join (select 'a' g) t2 using(g)
-- expect-diff: open audit finding
update t join (select 'a' x) s on s.x=t.g set t.i=5
-- expect-diff: open audit finding
select i from t
-- expect-diff: open audit finding
delete t from t join (select 'a' x) s on s.x=t.g
select count(*) from t
