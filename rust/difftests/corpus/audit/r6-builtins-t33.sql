create table n(id int primary key,s varchar(20),v varbinary(10))
create table r(v varbinary(20))
insert into n values(1,'a',x'ff41')
select hex(x) from (select s x from n union all select x'ff') z
-- expect-diff: open audit finding
show warnings
select hex(x) from (select s x from n union all select v from n) z
select hex(x) from (select 'a' x union all select x'ff41') z
select hex(x) from (select s x from n union all select cast(x'ff' as binary)) z
select hex(x) from (select s x from n union all select unhex('ff')) z
select hex(x) from (select s x from n union all select x'e4b8ad') z
select hex(x) from (select s x from n union all select b'11111111') z
select hex(ifnull(null,x'ff')),hex(if(1,x'ff','a')),hex(coalesce(null,x'ff','a')),hex(case when 1 then x'ff' else 'a' end)
insert into r select x from (select s x from n union all select x'ff41') z
select hex(v) from r
delete from r
insert into r select s from n union all select x'ff41'
select hex(v) from r
select count(distinct x) from (select x'fe' x union all select s from n union all select x'ff') z
with recursive c as (select s x,1 k from n union all select x'ff',k+1 from c where k<2) select hex(x) from c
prepare p from 'select hex(x) from (select s x from n union all select ?) z'
set @b=x'ff41'
execute p using @b
-- expect-diff: open audit finding
select hex(x) from (select s x from n except select x'ff') z
