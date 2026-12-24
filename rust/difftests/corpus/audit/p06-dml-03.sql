create table j(id int primary key, j json)
insert ignore into j values(1,'{bad'),(2,'1')
select * from j
