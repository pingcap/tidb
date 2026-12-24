create table f(id int primary key, a int, s varchar(100), n int, j varchar(50), unique key as_(a,s), unique key s_(s))
insert into f values(1,1,'secret1',7,'{"a":'),(2,2,'secret2',8,'[1]')
create table g(id int primary key, a int, s varchar(100), n int, j varchar(50), unique key an(a,n))
insert into g values(1,1,'hidden',7,'{"a":'),(2,2,'hidden',7,'[1]')
-- expect-diff: open audit finding
select id from g where cast(j as json) is null
-- expect-diff: open audit finding
select id from g where json_extract(j,'$.a')=1
-- expect-diff: open audit finding
select id from g where s regexp concat(s,'(')
prepare s1 from 'select id from g where s=? and cast(? as signed)=12'
set @v='12xy',@h='hidden'
execute s1 using @h,@v
-- expect-diff: open audit finding
show warnings
execute s1 using @h,@v
execute s1 using @h,@v
-- expect-diff: open audit finding
show warnings
create masking policy q1 on f(s) as mask_full(s) enable
create masking policy q2 on g(s) as mask_full(s) enable
create unique index gs on g(a,s)
select * from g
update g set a=1 where id=2
update g set a=1
update g set a=1 where s='hidden' and id=2
insert into g(id,a,s) values(3,1,'hidden')
insert into g(id,a,s,n) values(3,1,'hidden',99)
insert into g(id,a,n) values(3,1,7)
insert ignore into g(id,a,s,n) values(3,1,'hidden',99)
show warnings
update ignore g set a=1 where id=2
show warnings
replace into g(id,a,s,n) values(9,5,'hidden',7)
update g set s=concat(s,'x') where id=1
select id,a,n from g
insert into f(id,a,s) select id+10,a,s from f
insert into f(id,a,s) values(20,1,'secret2') on duplicate key update a=a+1
update f set s='secret2' where id=1
update f set s=(select s from (select s from f where id=2) x) where id=1
update f set a=2,s='secret2' where id=1
alter table g add unique index gs2(s)
create table h as select 1
create table h2(x varchar(100) primary key)
insert into h2 select s from g
insert into h2 select concat(s,'') from g
insert into h2 select 'q' from g where s<>''
insert into h2 values('q')
insert ignore into h2 select 'w' from g where s<>''
show warnings
begin
select id from g where s='hidden'
insert into h2 values('b'' for key ''tail')
-- expect-diff: open audit finding
insert into h2 values('b'' for key ''tail')
insert ignore into h2 values('b'' for key ''tail')
-- expect-diff: open audit finding
show warnings
rollback
delete from g where s+0=0 and id=1
show warnings
update g set n=5 where cast(s as signed)=0
update g set n=s where id=2
-- expect-diff: open audit finding
insert into g(id,n) select 77,s from f where id=1
explain update g set n=5 where s='hidden'
explain delete from g where s='hidden'
explain insert into h2 select id from g where s='hidden'
