create table e1(en enum('a','3'))
insert into e1 values('3')
select json_valid(en) from e1
