create table norm(a int)
create temporary table n1 (id int primary key, a int)
insert into n1 values (1,10),(2,20)
begin pessimistic
insert into norm values (1)
update n1 set a=11 where id=1
commit
select * from norm
