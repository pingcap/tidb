create table m(id int primary key, s varchar(100), n int, j varchar(100), d varchar(30), key(n))
create table u(k varchar(100) primary key, i int, dt datetime, e json, c char(3), un int unsigned)
insert into m values(1,'secret''s a'' for key ''leak',7,'{"a":','2020-13-45'),(2,'zz',8,'[1]','x'),(3,'12abc',9,'q','2020-01-01')
create masking policy p1 on m(s) as case when current_user()='nobody@%' then s else 'xxx' end enable
create masking policy p2 on m(j) as case when current_user()='nobody@%' then j else 'xxx' end enable
create masking policy p3 on m(d) as case when current_user()='nobody@%' then d else 'xxx' end enable
create masking policy p4 on m(n) as case when current_user()='nobody@%' then n else 0 end enable
-- expect-diff: open audit finding
select * from m
-- expect-diff: open audit finding
select id from m where s=0
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from m where cast(s as signed)>0
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from m where cast(j as json) is null
-- expect-diff: open audit finding
select id from m where json_extract(j,'$.a')=1
-- expect-diff: open audit finding
select id from m where cast(d as date) is null
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from m where s regexp concat(s,'(')
-- expect-diff: open audit finding
select id from m where cast(concat(n,'e400') as double)>1
-- expect-diff: open audit finding
select id from m where n+9223372036854775807>0
-- expect-diff: open audit finding
select id from m where exp(n*1000)>0
-- expect-diff: open audit finding
select id from m where id/(n-7)>0
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from m where convert_tz('2020-01-01',s,'+00:00') is null
-- expect-diff: open audit finding
select id from m where str_to_date(d,'%Y')>0
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from m where timestampadd(year,n*2000,'2020-01-01') is null
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from m where inet6_aton(s) is null
-- expect-diff: open audit finding
select id from m where format(n,2,s)='x'
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from m where cast(s as decimal(3,1))>0
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from m where cast(n as time)>0
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from m where char_length(s)>(select n from m)
-- expect-diff: open audit finding
select id from m where from_base64(s) is null
-- expect-diff: open audit finding
select id from m where get_lock(s,0) is null
-- expect-diff: open audit finding
select id from m where get_lock(repeat(s,9),0) is null
-- expect-diff: open audit finding
select id from m where make_set(n,s)='x' and aes_decrypt(s,'a') is null
-- expect-diff: open audit finding
insert into u(k) select s from m where id=1
-- expect-diff: open audit finding
insert into u(k) select s from m where id=1
-- expect-diff: open audit finding
insert into u(k,i) select id+10,s from m where id=2
-- expect-diff: open audit finding
insert into u(k,c) select id+20,s from m where id=1
-- expect-diff: open audit finding
insert into u(k,un) select id+30,-n from m where id=1
-- expect-diff: open audit finding
insert into u(k,e) select id+40,j from m where id=1
-- expect-diff: open audit finding
insert into u(k,dt) select id+50,d from m where id=1
begin
-- expect-diff: open audit finding
select id from m where s='zz'
-- expect-diff: open audit finding
insert into u(k) values('zz'),('zz')
-- expect-diff: open audit finding
insert into u(i,k) values('abc','n')
select cast('12xy' as signed)
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select json_extract('{x','$.a')
commit
select cast('12xy' as signed)
show warnings
-- expect-diff: open audit finding
explain select id from m where s='zz' and n=8
-- expect-diff: open audit finding
explain select id from m where n=8
-- expect-diff: open audit finding
select id from m where id=1 and s=0
-- expect-diff: open audit finding
show warnings
select x from (select 1 x, s from m) q where x='1z'
show warnings
set @v='12xy'
prepare st from 'select id from m where s=? and cast(? as signed)=12'
-- expect-diff: open audit finding
execute st using @v,@v
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
execute st using @v,@v
