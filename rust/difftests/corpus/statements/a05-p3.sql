create table cn(a decimal(10,4),b int)
insert into cn values(1,3)
with recursive c as (select a/b x from cn union distinct select a/b from cn) select * from c
with recursive c as (select a/b x, 1 n from cn union distinct select x,n+1 from c where n<3) select * from c
with recursive c as (select a/b x, 1 n from cn union all select x,n+1 from c where n<3) select * from c
create table wd(a decimal(65,30),b decimal(65,30))
insert into wd values(1,3)
select round(a,30),truncate(a,30) from wd
create table rs(a decimal(65,0))
insert into rs values(5)
select round(a,10),round(a,30),truncate(a,30) from rs
select a div 7 from rs
select 100000000000000000000000000000000000000000000000000000000000/5
select 1000000000/5, 10/3, 0.1/0.3
