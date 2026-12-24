set sql_mode=''
create table g(i int primary key, s varchar(10), v int as (cast('12abc' as signed)+i) virtual, w int as (cast(s as signed)) virtual, x int as (cast(s as signed)) stored, y date as (date_add('2020-02-30', interval i day)) virtual, key(w))
show warnings
insert into g(i,s) values (1,'1a'),(2,'zz'),(3,'3')
-- expect-diff: open audit finding
show warnings
select * from g
show warnings
select v from g where i=1
-- expect-diff: open audit finding
show warnings
select i from g where w=1
show warnings
select i from g where w=0
show warnings
update g set s='4b' where i=1
show warnings
select i,s from g where i=1
show warnings
set sql_mode=default
select * from g
show warnings
select i from g where cast(s as signed)=4
show warnings
update g set s='5b' where i=2
show warnings
insert into g(i,s) values (9,'9b')
show warnings
select i,w from g where w>0 order by w
show warnings
explain select i from g where v=13
show warnings
delete from g where i=1
show warnings
admin check table g
create table lj1(id int primary key,a int)
create table lj2(id int primary key,a int, key(a))
insert into lj1 values(1,1),(2,2),(3,null)
insert into lj2 values(1,1),(4,4)
prepare p from 'select lj1.id,lj2.a from lj1 left join lj2 on lj1.a=lj2.a where ifnull(lj2.a,?)=1 order by 1'
set @a=5
execute p using @a
set @a=1
execute p using @a
show warnings
prepare p from 'select lj1.id,lj2.a from lj1 left join lj2 on lj1.a=lj2.a where lj2.a>? or ? order by 1'
set @a=0,@b=0
execute p using @a,@b
set @b=1
execute p using @a,@b
prepare p from 'select lj1.id,lj2.a from lj1 left join lj2 on lj1.a=lj2.a where (lj2.a is null)=? order by 1'
set @b=0
execute p using @b
set @b=1
execute p using @b
prepare p from 'select lj1.id,lj2.a from lj1 left join lj2 on lj1.a=lj2.a and lj1.id>? where lj2.a<=>? order by 1'
set @a=0,@b=1
execute p using @a,@b
set @b=null
execute p using @a,@b
prepare p from 'select lj1.id,lj2.a from lj1 left join lj2 on lj1.a=lj2.a where if(?,lj2.a,1)=1 order by 1'
set @b=1
execute p using @b
set @b=0
execute p using @b
prepare p from 'select lj1.id,lj2.a from lj1 left join lj2 on lj1.a=lj2.a where lj2.a=? order by 1'
execute p using @a
execute p using @a
