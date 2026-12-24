select date_add('2024-01-01',interval x'35' day)
create table q(id int primary key,dt datetime,en enum('5','10'),s varchar(40))
insert into q values(1,'2024-01-31 10:00:00','10','')
update q set s=date_add(dt,interval en day)
select s from q
update q set dt=date_add(dt,interval 1.5e0 day)
select dt from q
