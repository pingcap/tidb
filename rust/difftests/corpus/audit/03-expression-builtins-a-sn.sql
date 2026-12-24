create table t(id int primary key,a decimal(10,2),b decimal(10,3),i int,u bigint unsigned,f float,db double,s varchar(30),dt datetime(3),da date,tm time(2),y year,en enum('a','1','abc'),st set('a','b','1'),j json,vb varbinary(20),bt bit(10))
insert into t values(1,1.50,3.000,1,5,0.1,2.25,'abc','2024-01-31 10:11:12.345','2024-01-31','10:11:12.34',2024,'1','a,b','{"a":1.5,"b":"x"}','12ab',49)
insert into t values(2,-2.25,0.700,7,0,-3.7,1e10,'1.5','2024-02-29 23:59:59.999','2024-02-29','-01:02:03.50',2001,'abc','1','{"a":"q","b":[1]}','a1',2)
set @v=1.50
