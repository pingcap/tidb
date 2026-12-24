create table e1(id int primary key,f float,s varchar(20))
insert into e1 values(1,0.1,''),(2,2.55,'')
update e1 set s=round(f,2)
select id,s from e1
