create table q(id int primary key, bt bit(10), en enum('5','10'), st set('5','10'), bu bigint unsigned, i int, dt datetime, s varchar(60), f double, dd decimal(10,2), tm time, j json)
insert into q values(1,2,'10','10',18446744073709551615,-1,'2024-01-31 10:00:00','x',2.5,2.5,'10:00:00','3')
update q set s=elt(bt,'a','b')
update q set s=round(12.345,bt)
update q set s=left('abcdef',bt)
update q set s=make_set(bt,'a','b')
update q set s=date_add(dt,interval en day)
select s from q
update q set s=date_add(dt,interval st day)
select s from q
update q set s=greatest(bu,i)
select s from q
update q set s=least(bu,i)
select s from q
update q set s=date_add(dt,interval f day)
select s from q
update q set s=date_add(dt,interval f second)
select s from q
update q set s=date_add(dt,interval f hour)
select s from q
update q set s=date_add(dt,interval j day)
select s from q
update q set s=str_to_date(concat('Jan',' 5 2024'),'%b %d %Y')
select s from q
insert into q(id,s) values(2,str_to_date('Jan 5 2024','%b %d %Y'))
insert into q(id,s) values(3,date_add('2024-01-01',interval '10' day)),(4,convert_tz('2024-01-01','utc','asia/shanghai'))
-- expect-diff: open audit finding
select id,s from q
@select greatest(18446744073709551615,-1),least(18446744073709551615,-1),greatest(-1,18446744073709551615)
@select greatest(bu,i),least(bu,i) from q
prepare p from 'select elt(?,"a","b"),date_add("2024-01-31",interval ? day)'
set @a=2
set @b=2.5
set @c='2.5'
set @d=x'35'
@execute p using @a,@a
@execute p using @a,@b
@execute p using @a,@c
@execute p using @a,@d
prepare p2 from 'select ?+1,?-1,concat(?,1),? div 2,?/3,cast(? as signed),hex(?),? like "2%",?=2.5,greatest(?,1),if(?,1,0),round(?),?|0'
@execute p2 using @b,@b,@b,@b,@b,@b,@b,@b,@b,@b,@b,@b,@b
@execute p2 using @c,@c,@c,@c,@c,@c,@c,@c,@c,@c,@c,@c,@c
@execute p2 using @d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d
@execute p2 using @n,@n,@n,@n,@n,@n,@n,@n,@n,@n,@n,@n,@n
