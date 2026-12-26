-- 42
select regexp_like('a','a{3,1}')
select regexp_like('a','a**')
select regexp_like('a','a*+')
select regexp_like('a','a+*?')
select regexp_like('a','a{1001}')
select regexp_like('a','a{2}{3}')
select regexp_like('a','(a{500}){500}')
select regexp_like('a','*')
select regexp_like('a','+a')
select regexp_like('a','(*a)')
select regexp_like('a','a|*')
select regexp_like('a','^*')
select regexp_like('a','x{2,1}y')
select regexp_like('a','?')
select regexp_like('a','{1}')
select regexp_like('a','a{1,1001}')
select regexp_like('a','a{1001,}')
select regexp_like('a','a{,3}')
select regexp_like('a','a{2')
select regexp_like('a','(?P<n>a)(?P<n>b)')
select regexp_like('a','(?P<1>a)')
select regexp_like('a','(?z)a')
select regexp_like('a','[b-a]')
select regexp_like('a','a\\8')
select cast('1e500' as json)
select cast('-1e500' as json)
select cast('[1,1e500]' as json)
select cast('{"a":1e999}' as json)
select json_extract('1e500','$')
select json_valid('1e500')
create table j42(j json)
insert into j42 values('1e500')
insert into j42 values(' ')
insert into j42 values('')
select cast(' ' as json)
select cast('\t\n' as json)
select cast('' as json)
select json_extract(' ','$')
select json_valid(' '),json_valid('')
select json_type(' ')
select time_format('1:2:3',x'e4b8')
select hex(time_format('1:2:3',x'e4b8'))
select hex(time_format('1:2:3',x'ff25'))
select hex(time_format('1:2:3',x'e4b84825'))
select hex(date_format('2020-01-01',x'e4b8'))
select hex(date_format('2020-01-01',x'e4b82559'))
-- 45
set timestamp=1706666666
select cast(time'10:0:0' as year)
select cast(cast('10:0:0' as time) as year)
select year(time'10:0:0')
select cast(time'10:0:0' as datetime)
create table y45(t time, y year)
insert into y45(t) values('10:0:0')
update y45 set y=t
select y from y45
insert into y45(y) values(time'10:0:0')
insert into y45(y) select t from y45
select y from y45
select cast(t as year) from y45
alter table y45 modify t year
select t from y45
set timestamp=default
-- 46
prepare p46 from 'select regexp_instr(?,?,1)'
prepare p46a from 'select regexp_instr(?,?)'
prepare p46b from 'select json_contains(?,?,true)'
prepare p46c from 'select regexp_like(?,?)'
prepare p46d from 'select regexp_substr(?,?)'
prepare p46d from 'select regexp_substr(?,?,1)'
prepare p46d from 'select regexp_replace(?,?,?,1)'
prepare p46b from 'select json_contains(?,?)'
prepare p46b from 'select json_contains(?,1)'
-- 47
create table z47(id int primary key,x varchar(20),i int,a decimal(10,2))
insert into z47 values(1,'',7,1.5)
insert into z47(id,x) values(9,greatest(7,1.50))
select x from z47 where id=9
insert into z47(id,x) values(10,coalesce(7,1.50))
insert into z47(id,x) values(11,least(1,1.50))
select x from z47 where id in (10,11)
update z47 set x=greatest(greatest(i,a),1) where id=1
select x from z47 where id=1
update z47 set x=greatest(i,a) where id=1
select x from z47 where id=1
update z47 set x=coalesce(i,a) where id=1
select x from z47 where id=1
update z47 set x=coalesce(coalesce(i,a),1) where id=1
select x from z47 where id=1
update z47 set x=greatest(i,1.50) where id=1
select x from z47 where id=1
select greatest(7,1.50),coalesce(7,1.50),concat(coalesce(7,1.50)),concat(greatest(7,1.50))
insert into z47(id,x) values(12,concat(greatest(7,1.50)))
select x from z47 where id=12
insert into z47(id,x) values(13,greatest(1.50,7,1)),(14,nullif(7,1.50)),(15,if(1,7,1.50))
select id,x from z47 where id>12 order by id
insert into z47(id,x) select 20,greatest(7,1.50)
select x from z47 where id=20
-- NEW1
select hex(1)
select date(x'ff')
select hex(vec_from_text('[1]'))
select cast(vec_from_text('[1]') as char)
