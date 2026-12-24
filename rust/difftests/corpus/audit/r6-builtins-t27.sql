create table t(id int primary key,e enum('a','b'),b bit(8),y year,f float,d date,s set('x','y'),v varbinary(5),du time(3),u int unsigned)
insert into t values(1,'b',x'31',2001,1.1,'2024-01-02','x,y',x'ff31','01:02:03.123',7)
set @e=(select e from t),@b=(select b from t),@y=(select y from t),@f=(select f from t),@d=(select d from t),@s=(select s from t),@v=(select v from t),@du=(select du from t),@u=(select u from t)
set @x=x'41',@bb=b'01',@dt=timestamp'2024-01-02 03:04:05.5',@dd=date'2024-01-02',@tt=time'01:02:03',@t=true,@big=18446744073709551615,@dec=1.50,@n=null
prepare s from 'select hex(?),?+0,concat(?),length(?),json_array(?),cast(? as char),?=?'
execute s using @e,@e,@e,@e,@e,@e,@e,@e
execute s using @b,@b,@b,@b,@b,@b,@b,@b
execute s using @y,@y,@y,@y,@y,@y,@y,@y
execute s using @f,@f,@f,@f,@f,@f,@f,@f
execute s using @d,@d,@d,@d,@d,@d,@d,@d
execute s using @s,@s,@s,@s,@s,@s,@s,@s
-- expect-diff: open audit finding
execute s using @du,@du,@du,@du,@du,@du,@du,@du
execute s using @u,@u,@u,@u,@u,@u,@u,@u
execute s using @x,@x,@x,@x,@x,@x,@x,@x
execute s using @bb,@bb,@bb,@bb,@bb,@bb,@bb,@bb
execute s using @dt,@dt,@dt,@dt,@dt,@dt,@dt,@dt
execute s using @dd,@dd,@dd,@dd,@dd,@dd,@dd,@dd
-- expect-diff: open audit finding
execute s using @tt,@tt,@tt,@tt,@tt,@tt,@tt,@tt
execute s using @t,@t,@t,@t,@t,@t,@t,@t
execute s using @big,@big,@big,@big,@big,@big,@big,@big
execute s using @dec,@dec,@dec,@dec,@dec,@dec,@dec,@dec
execute s using @n,@n,@n,@n,@n,@n,@n,@n
prepare v from 'select hex(?),hex(concat(?,"a"))'
execute v using @v,@v
execute v using @x,@x
execute v using @b,@b
prepare w from 'select id from t where e=? and s=? and b=? and y=? and d=? and du=? and u=? and v=?'
execute w using @e,@s,@b,@y,@d,@du,@u,@v
execute w using @e,@s,@b,@y,@d,@du,@u,@v
prepare w from 'select id from t where e=?'
execute w using @e
prepare w from 'select id from t where s=?'
execute w using @s
prepare w from 'select id from t where b=?'
execute w using @b
prepare w from 'select id from t where v=?'
execute w using @v
prepare w from 'select id from t where f=?'
execute w using @f
prepare w from 'select id from t where d=? and du=?'
execute w using @dt,@tt
execute w using @d,@du
