create table e1(id int primary key,en enum('a','3'))
insert into e1 values(1,'3')
select mask_full(en) from e1
select 1
