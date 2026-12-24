create table t(id int, a varchar(10) collate utf8mb4_general_ci, b varchar(10) collate utf8mb4_bin, l varchar(10) charset latin1, g varchar(10) charset gbk, bi varbinary(10))
insert into t values(1,'a','A','a','a','a'),(2,'B','b','b','b','B'),(3,null,'c','c','c',null)
create table n(x int, y int)
insert into n values(3,1),(1,2),(2,3),(null,0)
select x.u, t.a from (select cast(id as char) u from t) x join t on x.u = t.a
select concat(x.u, t.a) from (select cast(id as char) u from t) x join t
select x.u from (select cast(id as char) u from t) x union select a from t
select concat(x.u, t.l) from (select cast(id as char) u from t) x join t
select concat(x.u, t.g) c, collation(concat(x.u, t.g)), coercibility(concat(x.u,t.a)) from (select cast(id as char) u from t) x join t order by c
select coercibility(u), coercibility(v), coercibility(w), coercibility(z) from (select concat(a,'x') u, 'x' v, 1 w, user() z from t) x limit 1
-- expect-diff: open audit finding
select coercibility(u) from (select (first_value(a) over ()) collate utf8mb4_bin u from t) x limit 1
select coercibility(u) from (select concat(first_value(a) over (),'x') u from t) x limit 1
select coercibility(u) from (select concat(row_number() over (),'x') u from t) x limit 1
-- expect-diff: open audit finding
select x.u from (select (first_value(a) over ()) collate utf8mb4_bin u from t) x join t on x.u=t.a
select x.u from (select a collate utf8mb4_bin u from t) x join t on x.u=t.a
select x.u from (select a u from t) x join t on x.u=t.b
select a from t union select b from t
select a from t union select 'zz' order by a
select a collate utf8mb4_bin from t union select a from t order by 1
prepare s1 from 'select x,y from n order by ?'
set @p=1, @q=2, @z=0, @s='1', @n=null, @d=1.0, @big=3
execute s1 using @p
execute s1 using @q
-- expect-diff: open audit finding
execute s1 using @z
execute s1 using @s
execute s1 using @n
-- expect-diff: open audit finding
execute s1 using @big
prepare s2 from 'select x+1 k,y from n order by ? desc limit 2'
execute s2 using @p
execute s2 using @q
prepare s3 from 'select y,count(*) from n group by ? order by 1'
execute s3 using @p
prepare s4 from 'select x,y from n order by -? , y'
execute s4 using @p
prepare s5 from 'select x,y from n order by y limit ?'
execute s5 using @p
execute s5 using @s
execute s5 using @n
execute s5 using @d
set @neg=-1
execute s5 using @neg
prepare s6 from 'select x,y from n order by y limit ?,?'
execute s6 using @neg,@p
execute s6 using @p,@q
prepare s7 from 'select x from n union select y from n order by ?'
execute s7 using @p
-- expect-diff: open audit finding
execute s7 using @q
prepare s8 from 'select x, sum(y) over (order by ?) from n order by 1'
execute s8 using @p
prepare s9 from 'select group_concat(x order by ?) from n'
execute s9 using @p
-- expect-diff: open audit finding
execute s9 using @q
select x from n order by 3
select x from n order by 0
select x from n order by 1.0
select x from n order by '2'
select x from n order by (1)
select x from n order by +1
select x from n union select y from n order by 2
select group_concat(x order by 2) from n
select group_concat(x,y order by 2 desc) from n
select distinct x from n order by y
select distinct x+1 from n order by x+2
select distinct x+1 from n order by x
select distinct x+1 as y from n order by y
select distinct x, y from n order by x+y
select distinct count(x) from n group by y order by sum(x)
select distinct count(x) c from n group by y order by c+1
select distinct x from n order by (select 1)
-- expect-diff: open audit finding
select distinct x from n order by (select max(y) from n m where m.x=n.x)
-- expect-diff: open audit finding
select distinct x from n order by row_number() over (order by y)
select x from n union select y from n order by x+1
select x from n union select y from n order by n.x
select x from n union select y from n order by (select 1), x
select x a, y a from n order by a
select x a, x a from n order by a
select x a, y+0 a from n order by a
select y x, x from n order by x+0
select x as y from n order by y+0, x
select x as y from n having y>1 order by 1
select -x as x from n order by x
select -x as x from n order by -x
select x from n limit 18446744073709551615 offset 1
select x from n order by x limit 0
select count(*) from (select x from n limit 1,0) z
