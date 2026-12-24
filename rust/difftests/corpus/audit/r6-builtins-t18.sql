set sql_mode=''
create table g(id int primary key, s varchar(40), i bigint, r time(3), v varchar(60))
insert into g(id,s,i) values(1,'18446744073709551615',240102030405),(2,'9223372036854775808',101112),(3,'99999999999999999999',5),(4,'9223372036854775807',null),(5,'-18446744073709551615',null),(6,'10000000000000',null),(7,'20240102030405',null),(8,'99999999999',null),(9,'18446744073709551615.5',null),(10,'18446744073709551615x',null)
select id,cast(s as time),cast(s as time(3)),time(s),addtime(s,'0:0:1'),hour(s),time_to_sec(s) from g
update g set v=cast(s as time)
select id,v from g
update g set r=s
select id,r from g
select id from g where cast(s as time) is null
select cast('18446744073709551615' as time)
show warnings
select cast('9223372036854775808' as time)
show warnings
update g set v=cast(i as time(2))
-- expect-diff: open audit finding
select id,v from g
select id,concat(cast(i as time(2))) from g
select hex(cast('\n7' as char(2) character set ascii)),hex(cast('\n7' as char(2)))
