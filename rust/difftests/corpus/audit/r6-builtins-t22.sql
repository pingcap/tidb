create table yy(id int primary key,y year not null,yn year)
insert into yy values(1,2001,2001),(2,0,null),(3,2155,2155),(4,2024,2024)
select id from yy where y < date'2024-01-02' order by id
select id from yy where y >= date'2024-01-02' order by id
select id from yy where yn <= date'2024-01-02' order by id
select id from yy where yn > timestamp'2024-01-02 03:04:05' order by id
select id from yy where yn = date'2024-01-02' order by id
select id from yy where yn between date'2020-01-02' and date'2100-01-01' order by id
select id from yy where yn > cast('2024-01-02' as date) order by id
select id from yy where cast('2024-01-02' as date) < yn order by id
delete from yy where yn > date'2024-01-02'
select id from yy order by id
