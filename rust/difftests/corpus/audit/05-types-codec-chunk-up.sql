select upper(convert('ǹ' using gbk))
create table g(a varchar(5) charset gbk)
insert into g values('ǹ')
select upper(a) from g
select hex(upper(a)) from g
