create table e1(id int primary key, u int, s varchar(20), v varbinary(20), i int)
insert into e1 values(1,1,'5x',x'3132ff',1),(2,2,'0x',x'2d37ff',2),(3,3,'7',x'39',3)
delete from e1 where id=1 and s+1>0
delete from e1 where id=1 and 1/0 is null
delete from e1 where id=1 and i/0 is null
delete from e1 where id=1 and not s
delete from e1 where id=1 and (s or 0)
delete from e1 where id=1 and (s and u)
delete from e1 where id=1 and concat(s)
delete from e1 where id=1 and u=1 and s
delete from e1 where id=1 and v
select id from e1
set tidb_enable_vectorized_expression=0
delete from e1 where u=1 and s
select id from e1
delete from e1 where id>1 and s
select id from e1
@select id from e1 where s
@select id from e1 where id=2 and s
@select if(s,1,2),case when s then 1 else 2 end,not s,s and 1,s or 0,s xor 1,s is true,s is false from e1
set tidb_enable_vectorized_expression=1
@select if(s,1,2),case when s then 1 else 2 end,not s,s and 1,s or 0,s xor 1,s is true,s is false from e1
@select id from e1 where id=2 and s
@select id from e1 where id=2 and concat(s,'y')
@select e1.id from e1 join e1 b on e1.id=b.id and e1.s where e1.id>0
@select e1.id from e1 left join e1 b on e1.id=b.id and concat(e1.s,b.s)
@select u,max(s) m from e1 group by u having m
