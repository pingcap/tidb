create table z(id int primary key,dt datetime(3),dd datetime,u bigint unsigned,s varchar(30),f float,a decimal(10,2),r double,da date)
insert into z values(1,'2024-01-31 10:11:12.345','2024-01-31 10:11:12',0,'x',0.1,1.5,0,'2024-01-31')
select unix_timestamp(dt),unix_timestamp(dd),unix_timestamp(da) from z
select unix_timestamp(dt)+0e0 from z
select cast(unix_timestamp(dt) as double) from z
select cast(unix_timestamp(dd) as double) from z
select sqrt(unix_timestamp(dt)) from z
select sign(unix_timestamp(dt)) from z
select unix_timestamp(dt)*1.0e0 from z
select unix_timestamp(dt)>1e0 from z
select id from z where unix_timestamp(dt)>1e0
update z set r=unix_timestamp(dt)
select r from z
select cast(unix_timestamp('2024-01-31 10:11:12.345') as double)
select sum(unix_timestamp(dt)),avg(unix_timestamp(dt)),std(unix_timestamp(dt)) from z
select cast(a+dt as double),sqrt(a),cast(a/3 as double) from z
@select unix_timestamp(1/3),unix_timestamp(0.1e0),unix_timestamp(f),unix_timestamp(0.1),unix_timestamp(a),unix_timestamp(0),unix_timestamp('0.1'),unix_timestamp(1) from z
@select unix_timestamp(u-1) from z
@select microsecond(u-1) from z
@select hour(u-1) from z
@select year(u-1) from z
@select date(u-1) from z
@select unix_timestamp(date(f)),cast(f as datetime),cast(f as date),cast(1/3 as datetime),date(f) from z
