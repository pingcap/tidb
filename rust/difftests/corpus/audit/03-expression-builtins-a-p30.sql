create table g(id int primary key,a varchar(10),b int as (a+'1x') virtual,c int as (a+'2y') stored,d date as (date_add('2024-01-31x',interval 1 day)) virtual)
insert into g(id,a) values(1,'1')
show warnings
create table g2(id int primary key,a int,b int as (a+'1x') virtual,index(b))
insert into g2(id,a) values(1,1)
set sql_mode=''
insert into g2(id,a) values(1,1)
show warnings
insert into g(id,a) values(1,'1')
show warnings
@select * from g
@select id from g where b=2
@select b+1 from g
@select b from g2 where b=2
@select id from g where a+'1x'=2
@select * from g2 where a+'1x'=2
explain format='brief' select * from g2 where a+'1x'=2
set sql_mode=default
@select * from g
update g set a='2' where id=1
update g2 set a=5 where b=2
delete from g2 where b=2
alter table g2 add column z int as (id+'3x') virtual
@select * from g2
