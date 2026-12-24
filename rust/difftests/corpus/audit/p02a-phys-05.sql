create table n1 (id int primary key, a int)
create table n2 (id int primary key, a int, b int, s varchar(20), d datetime)
insert into n1 values (1,1),(2,2),(3,3)
insert into n2 values (1,1,5,'x','2020-01-01')
select n1.id,n2.id from n1 left join n2 on n1.a=n2.a where coalesce(n2.s, database()) = database()
set time_zone='+08:00'
select n1.id,n2.id from n1 left join n2 on n1.a=n2.a where hour(from_unixtime(ifnull(n2.b, 0))) = 8
