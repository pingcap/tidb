create table q(id int primary key, s varchar(40), dt datetime, tm time, da date, i int, bi bigint)
insert into q values(1,'2024-01-31 10:11:12.345','2024-01-31 10:11:12','10:00:00','2024-01-31',5,0)
@select str_to_date('Mar 5 2024','%b %d %Y'),str_to_date('Mar','%b'),str_to_date('2024-03-05','%Y-%m-%d'),str_to_date('2024 March 5','%Y %M %d'),str_to_date('2024-01-05 03','%Y-%m-%d %h')
@select str_to_date('2024-01-01 12:30:00','%Y-%m-%d %h:%i:%s'),str_to_date('2024-01-01 12:30','%Y-%m-%d %I:%i'),str_to_date('01/02/2024 12:15:00 AM','%m/%d/%Y %h:%i:%s %p'),str_to_date('01/02/2024 12:15:00 PM','%m/%d/%Y %h:%i:%s %p'),str_to_date('01/02/2024 11:15:00 PM','%m/%d/%Y %r')
update q set s=date_add(s,interval 1 day)
select s from q
update q set s=date_add('2024-01-31 10:11:12.345',interval 1 day)
select s from q
@select date_add('2024-01-31 10:11:12.345',interval 1 day),date_add('2024-01-31 10:11:12.5',interval 1 second),date_sub('2024-01-31 10:11:12.10',interval 1 month)
@select date_add(tm,interval 1.5e0 minute),date_add(tm,interval 1.5e0 hour),date_add(dt,interval 2.5e0 day),date_add('2024-01-01',interval 2.5e0 month) from q
update q set dt=date_add(dt,interval 1.5e0 day)
update q set dt=timestamp(bi)
update q set dt=timestamp(0)
insert into q(id,dt) values(2,timestamp(0))
update q set tm=time(cast(9223372036854775807 as unsigned)+1)
update q set s=timestampadd(day,1,da)
select id,s,dt,tm from q
@select convert_tz('9999-12-31 23:59:59','UTC','+08:00')
@select date_add(20240131,interval 1 day),date_add(20240131101112,interval 1 second),date_add(20240131.5,interval 1 day),date_add(20240131101112.345,interval 1 second),date_add(b'101',interval 1 day),date_add(240131,interval 1 day),date_add(101,interval 1 day)
create table b(id int primary key, bt bit(12))
insert into b values(1,1023),(2,101)
@select date_add(bt,interval 1 day) from b
create table c(id int primary key,s varchar(40))
insert into c select id,date_add(bt,interval 1 day) from b
update c,b set c.s=date_add(b.bt,interval 1 day) where c.id=b.id
select * from c
