create table yr(id int primary key, c year, key k(c))
insert into yr values (0,1901),(2,2000),(3,2024),(4,2155),(5,null)
select id from yr where c < date'2020-01-01'
select id from yr where c > date'2020-01-01'
