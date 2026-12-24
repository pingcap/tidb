create table q(id int primary key,t varchar(20),s varchar(30))
insert into q values(1,'abc','keep')
update q set s=date_add(t,interval 1 year)
select s from q
delete from q where date_add(t,interval 1 year) is null
select count(*) from q
