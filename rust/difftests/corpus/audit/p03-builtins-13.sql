create table e1(id int primary key,j json,s varchar(20))
insert into e1 values(1,'"x"','abc')
select j between s and j from e1
select id from e1 where j between s and j
