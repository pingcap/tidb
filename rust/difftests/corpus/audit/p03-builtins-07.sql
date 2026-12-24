create table z(id int primary key,v varbinary(20),b varbinary(20))
insert into z values(1,x'61ff62',null)
set sql_mode=''
select hex(cast(v as char)) from z
insert into z(id,b) select 2,cast(v as char) from z where id=1
select hex(b) from z where id=2
