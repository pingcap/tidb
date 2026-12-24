create table t(id int primary key,a int,b int,key(a))
insert into t values(1,1,10),(2,1,20),(3,2,30),(4,2,5),(5,null,7),(6,3,null)
prepare p1 from 'with c as (select id,a from t where id<?) select count(*) from c x join c y on x.a=y.a'
prepare p2 from 'with c as (select id,a+? k from t) select x.id,x.k from c x join c y on x.id=y.id order by 1'
prepare p3 from 'with recursive c as (select ? n union all select n+1 from c where n<?) select count(*),min(n) from c'
prepare p4 from 'with c as (select a,count(*) n from t where b>? group by a) select * from c x where x.n>=(select max(n) from c) order by a'
prepare p5 from 'with recursive c as (select id,a from t where id=? union all select t.id,t.a from t join c on t.id=c.id+? where t.id<10) select * from c'
prepare p6 from 'with c as (select id from t where a=?) select * from c x where id in (select id from c)'
set @x=3,@y=5
execute p1 using @x
execute p2 using @x
execute p3 using @x,@y
execute p4 using @x
execute p5 using @x,@y
execute p6 using @x
set @x=5,@y=7
-- expect-diff: open audit finding
execute p1 using @x
execute p2 using @x
execute p3 using @x,@y
execute p4 using @x
set @x=1,@y=2
-- expect-diff: open audit finding
execute p1 using @x
execute p2 using @x
execute p3 using @x,@y
execute p4 using @x
-- expect-diff: open audit finding
execute p5 using @x,@y
-- expect-diff: open audit finding
execute p6 using @x
