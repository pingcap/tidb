create table e(id int primary key,e enum('z','a','1','','m'),s set('z','a','1','m'),b bit(5),b8 bit(64),y year,t time(1),t0 time)
insert into e values(1,'z','z',b'1',x'ff',2020,'10:11:12.5','10:11:12'),(2,'a','a,z',b'101',x'ffffffffffffffff',0,'-00:00:00.5','-1:00:00'),(3,'1','1',b'11111',0,1901,'23:59:59.9','23:59:59'),(4,'','',0,1,2155,'838:59:59','838:59:59'),(5,'m','m,a',null,null,null,null,null)
select group_concat(e order by e) from e
select group_concat(e order by e desc) from e
select group_concat(s order by s) from e
select group_concat(id order by e) from e
select group_concat(id order by s desc) from e
select group_concat(id order by b) from e
select group_concat(distinct e order by e) from e
select group_concat(distinct s order by s desc) from e
select group_concat(id order by e,id),group_concat(id order by s,id) from e group by id%2
select group_concat(id order by y),group_concat(id order by t) from e
select id from e order by e
select id,row_number() over(order by e),row_number() over(order by s) from e
select count(distinct b) from e
select count(distinct b),count(distinct b8) from e
select count(distinct b),sum(id) from e
select count(distinct b) from e group by id%2
select count(distinct b,id) from e
select count(distinct e),count(distinct s),count(distinct y),count(distinct t) from e
select approx_count_distinct(b),approx_count_distinct(e) from e
select sum(distinct b),avg(distinct b),sum(b) from e
select max(b),min(b),max(e),min(e),max(s),min(s) from e
select id,cast(t as datetime),cast(t as datetime(1)),cast(t0 as datetime) from e
select time(cast(t as datetime)),time(cast(t as datetime(1))),time(timestamp(t)) from e
select time(cast(time'10:11:12.5' as datetime)),time(cast(time'23:59:59.999999' as datetime)),time(cast(time'10:11:12.567' as datetime(2)))
create table dd(id int primary key,d datetime,d2 datetime(1),ts timestamp,da date)
insert into dd(id,d,d2,ts,da) select id,t,t,t,t from e where id<4
select id,cast(y as char),concat(y),ifnull(y,'x'),length(y),hex(y),y='0000',y=0,json_array(y),cast(y as json),cast(y as binary),y like '0%',left(y,2),concat_ws(',',y,y),elt(1,y),y+0,md5(y) from e
select if(id>1,y,'x'),case when id>1 then y else 'x' end,coalesce(y,'a'),greatest(y,'0'),rpad(y,5,'x') from e
select y from e union select 'a'
-- expect-diff: open audit finding
select min(y),max(y),group_concat(y order by id),json_arrayagg(y) from e
create table cy(c char(4),v varchar(10),b varbinary(10))
insert into cy select y,y,y from e
select * from cy
select id from e where y='0000'
select id from e where y in ('0','2020')
create table v1(id int primary key,v vector(2))
insert into v1 values(1,'[1,2]'),(2,'[1,3]')
-- expect-diff: open audit finding
select a.id,b.id from v1 a join v1 b on a.v=b.v
select a.id,b.id from v1 a, v1 b where a.v<b.v
-- expect-diff: open audit finding
select id from v1 where v in (select v from v1)
select id from v1 where v='[1,2]'
select id from v1 where v=1
-- expect-diff: open audit finding
select unix_timestamp(v) from v1
select nosuch from v1
show warnings
-- expect-diff: open audit finding
select hex(v) from v1
-- expect-diff: open audit finding
show warnings
select not v from v1
-- expect-diff: open audit finding
show warnings
