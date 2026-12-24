set time_zone='+03:00'
select extract(day_hour from '2024-01-31 01:02:03+05:00')
select extract(day_second from '2024-01-31 01:02:03+05:00'),extract(day_minute from '2024-01-31 01:02:03Z')
create table q(id int primary key,v varchar(60),r bigint)
insert into q values(1,'2024-01-31 01:02:03+05:00',null)
select extract(day_hour from v) from q
update q set r=extract(day_hour from v)
select r from q
update q set r=extract(day_hour from '2024-01-31 01:02:03+05:00')
select r from q
select id from q where extract(day_hour from '2024-01-31 01:02:03+05:00')=3023
prepare p from 'select extract(day_hour from ?)'
set @a='2024-01-31 01:02:03+05:00'
execute p using @a
set time_zone='+00:00'
select extract(day_hour from '2024-01-31 01:02:03+05:00')
set time_zone='America/New_York'
select extract(day_hour from '2024-01-31 01:02:03+05:00'),extract(hour from '2024-01-31 01:02:03+05:00'),extract(day from '2024-01-31 01:02:03+05:00')
