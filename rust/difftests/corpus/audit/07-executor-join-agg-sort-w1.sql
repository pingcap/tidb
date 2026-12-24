create table w(id int primary key, i int, u bigint unsigned, d decimal(10,2), f double, dt datetime, s varchar(5), y year)
insert into w values(1,1,1,1.1,1.5,'2024-01-31','a',2020),(2,2,2,2.2,2.5,'2024-02-29','b',2021),(3,null,null,null,null,null,null,null),(4,4,18446744073709551615,99999999.99,-1e308,'9999-12-31',' ',2155),(5,-1,0,-5,1e308,'2023-02-28','A',1901)
select id,sum(i) over (order by i range '2' preceding) from w
select id,sum(i) over (order by i range '2x' preceding) from w
select id,sum(i) over (order by i range -1 preceding) from w
select id,sum(i) over (order by i range -0.4 preceding) from w
select id,sum(i) over (order by i range -0.6 preceding) from w
select id,sum(i) over (order by i range null preceding) from w
select id,sum(i) over (order by i range 1+1 preceding) from w
select id,sum(i) over (order by i range i preceding) from w
select id,sum(i) over (order by i range (select 1) preceding) from w
select id,sum(i) over (order by i range @x preceding) from w
select id,sum(i) over (order by i rows '2' preceding) from w
select id,sum(i) over (order by i rows 2.0 preceding) from w
select id,sum(i) over (order by i rows -1 preceding) from w
select id,sum(i) over (order by i rows null preceding) from w
select id,sum(i) over (order by i rows 18446744073709551615 preceding) from w
select id,sum(i) over (order by i rows between 18446744073709551615 following and unbounded following) from w
select id,sum(i) over (order by i rows between 3 following and 1 following) from w
select id,sum(i) over (order by i rows between 1 preceding and 3 preceding) from w
select id,sum(i) over (order by i rows between 1 following and 3 preceding) from w
-- expect-diff: open audit finding
select id,sum(i) over (order by i rows interval 1 day preceding) from w
select id,sum(i) over (order by i range interval 1 day preceding) from w
select id,sum(i) over (order by dt range 1 preceding) from w
select id,sum(i) over (order by s range 1 preceding) from w
select id,sum(i) over (order by i,id range 1 preceding) from w
select id,sum(i) over (range 1 preceding) from w
select id,sum(i) over (rows 1 preceding) from w
select id,sum(i) over (order by dt range interval -1 day preceding) from w
select id,sum(i) over (order by dt range interval null day preceding) from w
select id,sum(i) over (order by dt range interval '1 1' day_hour preceding) from w
select id,sum(i) over (order by dt range between interval 1 month preceding and interval 1 month following) from w
select id,sum(i) over (order by dt desc range between interval 1 month preceding and interval 1 year following) from w
select id,sum(i) over (order by dt range between interval 1000000 month preceding and interval 1 month preceding) from w
select id,count(*) over (order by u range 1 preceding) from w
select id,count(*) over (order by u desc range between 1 preceding and 1 following) from w
select id,count(*) over (order by u range between 1 following and 2 following) from w
select id,count(*) over (order by f range 1e308 preceding) from w
select id,count(*) over (order by f range between 1e307 preceding and 1e307 following) from w
select id,count(*) over (order by d range 0.05 preceding) from w
select id,count(*) over (order by i groups 1 preceding) from w
select id,sum(i) over (order by i rows between current row and unbounded following exclude current row) from w
select id,first_value(i) ignore nulls over (order by i) from w
select id,nth_value(i,2) from last over (order by i) from w
select id,first_value(i) respect nulls over (order by i) from w
select nth_value(i,0) over () from w
select nth_value(i,-1) over () from w
select nth_value(i,null) over () from w
select nth_value(i,i) over () from w
select nth_value(i,'2') over () from w
select nth_value(i,2.5) over () from w
select ntile(0) over () from w
select ntile(null) over () from w
select ntile(-1) over () from w
select ntile(i) over () from w
select id,ntile(3) over (order by i),ntile(18446744073709551615) over (order by i) from w
select lead(i,-1) over (order by i) from w
-- expect-diff: open audit finding
select lead(i,null) over (order by i) from w
-- expect-diff: open audit finding
select lead(i,i) over (order by i) from w
-- expect-diff: open audit finding
select lag(i,'1') over (order by i) from w
select id,lag(i,1,'zz') over (order by i),lead(dt,1,'2020') over (order by i),lead(d,1,3.14159) over (order by i),lead(u,1,-1) over (order by i),lead(s,5,12345678) over (order by i) from w
-- expect-diff: open audit finding
select id,lead(f,1,u) over (order by i),lead(y,1,'x') over (order by i),lag(i,1,1.6) over (order by i) from w
select id,lag(i,9223372036854775807) over (order by i),lag(i,18446744073709551615) over (order by i) from w
select group_concat(s) over () from w
-- expect-diff: open audit finding
select count(distinct i) over () from w
select id,sum(distinct i) over () from w
select id from w where row_number() over ()=1
select id,row_number() over () r from w having r=1
select sum(i) over w1,avg(i) over w1 from w window w1 as (partition by s order by i)
select sum(i) over (w1 order by i) from w window w1 as (partition by s)
select sum(i) over (w1 partition by i) from w window w1 as (partition by s)
select sum(i) over (w1) from w window w1 as (order by i rows 1 preceding)
select sum(i) over (w1 order by id) from w window w1 as (order by i)
select sum(i) over w2 from w window w1 as (order by i)
select sum(i) over w1 from w window w1 as (w2), w2 as (w1)
-- expect-diff: open audit finding
select sum(i) over w1 from w window w1 as (order by i),w1 as (order by i)
select id from w order by row_number() over (order by i desc)
select row_number() over (order by (select 1)) from w
select s,sum(sum(i)) over (order by s) from w group by s
select sum(row_number() over ()) from w
select row_number() over (order by sum(i)) from w
select row_number() over (partition by s order by i) x from w union select 1
-- expect-diff: open audit finding
prepare p from 'select id,sum(i) over (order by i range ? preceding) from w'
set @a=1,@b=-1,@c=null,@d='z'
-- expect-diff: open audit finding
execute p using @a
-- expect-diff: open audit finding
execute p using @b
-- expect-diff: open audit finding
execute p using @c
-- expect-diff: open audit finding
execute p using @d
prepare p from 'select id,sum(i) over (order by i rows ? preceding) from w'
execute p using @a
execute p using @b
execute p using @c
-- expect-diff: open audit finding
execute p using @d
prepare p from 'select id,nth_value(i,?) over (order by i),ntile(?) over (order by i),lead(i,?,?) over (order by i) from w'
execute p using @a,@a,@a,@a
execute p using @b,@a,@a,@a
execute p using @a,@b,@a,@a
execute p using @a,@a,@b,@a
execute p using @a,@a,@c,@c
execute p using @c,@a,@a,@d
