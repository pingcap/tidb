create table z(id int primary key,n bigint,s varchar(9),d decimal(5,2),f double,t datetime,j json)
insert into z values (1,1,'ab',1.5,2.5,'2024-01-02','1'),(2,null,null,null,null,null,null),(3,77,'',0,0,'2024-01-02','{}')
select id,cast(n as char(0)) from z
show warnings
select id,cast(n as binary(0)),cast(s as char(0)),cast(s as binary(0)),cast(d as char(0)),cast(f as binary(0)),cast(t as char(0)),cast(j as char(0)) from z
show warnings
select id,cast(n as binary(0)) is null,length(cast(n as binary(0))) from z
select null union all select n from z
select id,n from z where id=2 union all select null,null
select id,null x from z union all select id,s from z
select count(x),max(x) from (select null x from z union all select n from z) q
