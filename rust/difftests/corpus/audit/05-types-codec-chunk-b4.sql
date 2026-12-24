create table g(id int primary key,b bit(64),v varbinary(10))
insert into g values(1,x'ffffffffffffffff',x'ff'),(2,x'41',x'31ff')
create table j(id int primary key,j json)
-- expect-diff: open audit finding
insert into j select id,b from g
-- expect-diff: open audit finding
select * from j
insert into j select id+10,cast(b as json) from g
-- expect-diff: open audit finding
select * from j
-- expect-diff: open audit finding
select json_type(j),hex(cast(j as char)),json_unquote(j),length(j) from j
insert into j values(20,cast(x'22ff22' as json))
insert into j select 21,json_array(b) from g where id=1
insert into j select 22,json_object('a',v) from g where id=1
insert into j select 23,json_quote(convert(v using latin1)) from g where id=1
-- expect-diff: open audit finding
select * from j
set sql_mode=''
create table a(d date)
create table b(d datetime(2))
insert into a values('0000-00-00'),('2020-10-10')
insert into b values('0000-00-00'),('2020-10-10')
select d from a union all select d from b
select distinct cast(d as datetime(2)) from a
select cast(d as datetime(2)) from a group by 1
select cast(d as datetime(2)),count(*) from a group by d
select max(cast(d as datetime(2))),min(cast(d as datetime(2))) from a
select cast(d as datetime(2)) from a order by 1
select a.d,b.d from a join b on a.d=b.d
select json_array(cast(d as datetime(2))) from a
