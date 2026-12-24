create table t(id int primary key, a int, b varchar(10) collate utf8mb4_bin, c varchar(10) collate utf8mb4_general_ci)
insert into t values (1,1,'a','A'),(2,1,'b','B'),(3,2,'c','C')
with recursive c(n) as (select 1 union all select n+1 from c where n<5) select * from c
with recursive c(n) as (select 1 union all select n+1 from c where n<5 limit 2 offset 1) select * from c
with recursive c(n) as (select 1 union all select n+1 from c where n<5 limit 0) select * from c
with recursive c(n) as (select 1 union all select n+1 from c where n<5 limit 18446744073709551615 offset 2) select * from c
with recursive c(n) as (select 1 union all select n+1 from c where n<5 order by n) select * from c
with recursive c(n) as (select 1 union all select n+1 from c where n<5 union all select n+2 from c where n<3) select * from c
with recursive c(n) as (select 1 union select 1 union all select n+1 from c where n<5) select * from c
with recursive c(n) as (select 1 union all select 1 union select n+1 from c where n<5) select * from c
with recursive c(n) as (select 1 union distinct select n+1 from c where n<5 union all select n+1 from c where n<3) select * from c
with recursive c(n) as (select 1 union all select n+1 from c where n<5 except select 3) select * from c
with recursive c(n) as (select 1 except select n+1 from c where n<5) select * from c
with recursive c(n) as (select n from c union all select 1) select * from c
with recursive c(n) as (select n from c) select * from c
with recursive c(n) as (select 1 union all select a.n+b.n from c a, c b where a.n<5) select * from c
with recursive c(n) as (select 1 union all select n+1 from t where a in (select n from c)) select * from c
with recursive c(n) as (select 1 union all select sum(n) from c where n<5) select * from c
with recursive c(n) as (select 1 union all select n+1 from c where n<5 group by n) select * from c
with recursive c(n) as (select 1 union all select distinct n+1 from c where n<5) select * from c
with recursive c(n) as (select 1 union all select row_number() over () from c where n<5) select * from c
with recursive c(n) as (select 1 union all select n+1 from c where n<5 order by n limit 1) select * from c
with recursive c(n) as (select 1 union all (select n+1 from c where n<5 limit 1)) select * from c
with recursive c(n) as (select 'a' union all select concat(n,'b') from c where length(n)<5) select * from c
with recursive c(n) as (select cast('a' as char(10)) union all select concat(n,'b') from c where length(n)<5) select * from c
with recursive c(n,m) as (select 1 union all select n+1 from c where n<5) select * from c
with recursive c(n) as (select 1, 2 union all select n+1, 2 from c where n<5) select * from c
with recursive c as (select 1 n union all select n+1, 2 from c where n<5) select * from c
with c as (select a, b from t), d as (select * from c) select d.a, c.b from d join c using (a) order by 1,2
-- expect-diff: open audit finding
with c as (select 1), c as (select 2) select * from c
with c as (select * from c) select * from c
with t as (select * from t where id=1) select * from t
-- expect-diff: open audit finding
with t as (select 1 x) select t.x, test.t.x from t
with c as (select 1 as a) select * from c where exists (with c as (select 2 as a) select * from c where a=1)
with c as (select 1 as a), d as (with c as (select a+10 as a from c) select * from c) select * from d
with recursive c as (select 1 as a), d as (with c as (select a+10 as a from c) select * from c) select * from d
with c(x) as (select a from t) select x from c order by x limit 2
with c(x) as (select a from t) select /*+ merge() */ x, (select count(*) from c) from c order by x
with recursive c(n) as (select 1 union all select n+1 from c where n<5) select /*+ merge() */ * from c
with recursive c(n) as (select /*+ merge() */ 1 union all select n+1 from c where n<5) select * from c
with recursive a as (select max(id) m from t), c(n) as (select 1 union all select n+m from c, a where n<5) select * from c
with recursive c(n) as (select 1 union all select n+m from c, (select max(id) m from t) z where n<5) select * from c
with recursive c(n) as (select 1 union all select n+1 from c left join t on c.n=t.id where n<5) select * from c
with recursive c(n) as (select 1 union all select n+1 from t left join c on c.n=t.id where n<5) select * from c
with recursive c(n) as (select 1 union all select n+1 from c where n<5), d as (select * from c union all select n+100 from d where n<3) select * from d
with recursive c(n) as (select 1 union all select n+1 from c where n<5) select * from c x join c y on x.n=y.n+1
-- expect-diff: open audit finding
with recursive c(n) as (select 1 union all select n+1 from c where n<5) (select * from c limit 2) union all (select * from c where n=5)
with c as (select b, c from t) select * from c where b = c
select * from (with c as (select id from t) select * from c) z order by 1
select (with c as (select max(id) m from t) select m from c)
select id, (with c as (select max(id) m from t t2 where t2.a=t.a) select m from c) from t order by id
select id, (with recursive c(n) as (select t.id union all select n+1 from c where n<5) select max(n) from c) from t order by id
select id, (with recursive c(n) as (select t.id union all select n+1 from c where n<5) select count(*) from c) from t order by id
create view vc as with c as (select a from t) select c.a, d.a as z from c, c d
select count(*) from vc
create view vr as with recursive c(n) as (select 1 union all select n+1 from c where n<5) select * from c
select * from vr
with c as (select id, a from t for update) select * from c
with c as (select id,a from t) update t, c set t.a=c.a+1 where t.id=c.id and c.id=1
with c as (select id,a from t) delete from t where id in (select id from c where a=1)
with c as (select id,a from t) delete t from t join c on t.id=c.id where c.a=2
select * from t
insert into t with recursive c(n) as (select 10 union all select n+1 from c where n<12) select n, n, 'x', 'y' from c
select * from t
with recursive c(n) as (select 1.5 union all select n+1 from c where n<5) select * from c
with recursive c(n) as (select cast(1 as unsigned) union all select n-2 from c where n>0) select * from c
with recursive c(n) as (select null union all select 1 from c where n is null) select * from c
with recursive c(n) as (select 1 union all select n+1 from c) select * from c limit 3
with recursive c(n) as (select 1 union select mod(n+1,3) from c) select * from c
with recursive c(n) as ((select 1) union all (select n+1 from c where n<5) limit 3) select * from c
with recursive c(n) as ((select 1 union all select n+1 from c where n<5 limit 3)) select * from c
with recursive c(n) as (with d as (select 1 x) select x from d union all select n+x from c, d where n<5) select * from c
