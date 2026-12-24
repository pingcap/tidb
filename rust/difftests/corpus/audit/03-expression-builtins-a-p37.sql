create table z(id int primary key,a decimal(10,2),b decimal(10,3),i int,s varchar(60))
insert into z values(1,1.5,3,3,''),(2,2,7,7,'')
select concat(1/3),cast(1/3 as char),1/3,concat(2/7),concat(1.25/1.5),upper(1/3),length(1/3),concat(1/3+0),concat(-(1/3)),concat(abs(1/3)),concat(1/3/3),json_array(1/3),concat(round(1/3,3)),1/3='0.3333',concat(avg(1/3)),concat(1/8),concat(1 mod 0.3),concat(ifnull(1/3,1)),md5(1/3)=md5('0.3333')
select concat(a/b),concat(a/i),concat(i/7),cast(a/3 as char),length(1/i),upper(a/b),concat(-(a/b)),concat(a/b+0),concat(if(1,a/b,0)) from z order by id
select group_concat(a/b),concat(sum(a/b)),concat(avg(a)),concat(avg(a)/3),concat(sum(a)/3) from z
update z set s=a/b
select s from z
update z set s=concat(a/b)
select s from z
update z set s=concat(1/3,'|',a/3,'|',i/7)
select s from z
insert into z(id,s) values(3,1/3),(4,concat(1/3)),(5,upper(2/7))
insert into z(id,s) select id+10,a/b from z where id<3
insert into z(id,s) select id+20,concat(a/b) from z where id<3
select id,s from z order by id
select id from z where s=1/3
select id from z where concat(1/3)=s order by id
select concat(1/3) from z where id=1
set tidb_enable_vectorized_expression=0
select concat(a/b),concat(a/i),concat(1/3),length(1/i) from z where id<3 order by id
set tidb_enable_vectorized_expression=1
set div_precision_increment=10
select concat(1/3),concat(a/b),concat(a/i) from z where id<3 order by id
set div_precision_increment=0
select concat(1/3),concat(a/b),concat(7/2) from z where id<3 order by id
