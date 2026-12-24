create table q(id int primary key, s varchar(60), d datetime, t varchar(20), i int, tm time)
insert into q values(1,'x','2024-01-31 10:00:00','abc',3,'10:00:00')
update q set s=date_add(t,interval 1 year)
update q set s=date_add(t,interval 1 hour)
update q set s=date_add(i,interval 1 year)
update q set s=date_add(d,interval 'x' day)
update q set s=date_sub('abc',interval 1 day)
insert into q(id,s) values(2,date_add('abc',interval 1 year))
insert into q(id,s) select 3,date_add(t,interval 1 year) from q where id=1
update q set s=adddate(t,1)
update q set s=t + interval 1 day
update q set s=convert_tz(t,'+00:00','+01:00')
update q set s=date_add(tm,interval '900:0' hour_minute)
update q set s=date_add(d,interval 99999 year)
update q set s=date_add(d,interval 1e10 second)
delete from q where date_add(t,interval 1 year) is null
select id,s from q
set sql_mode=''
update q set s=date_add(t,interval 1 year)
show warnings
