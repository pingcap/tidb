create table z(id int primary key,v varbinary(20),s varchar(20),b varbinary(20))
insert into z values(1,x'61ff62','abc',null)
set sql_mode=''
@select hex(cast(v as char)) from z
@select hex(cast(v as char(2))) from z
@select hex(convert(v using utf8mb4)) from z
@select hex(cast(v as char charset gbk)) from z
@select hex(cast(x'61ff62' as char))
@select length(cast(v as char)),cast(v as char)='a',concat(cast(v as char),'x')='ax' from z
update z set b=cast(v as char)
select hex(b) from z
insert into z(id,b) select 2,cast(v as char) from z where id=1
select hex(b) from z where id=2
