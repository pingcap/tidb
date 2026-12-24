create table d(tm time(6))
insert into d values('12:34:56.789'),('23:59:59.9')
select time(cast(tm as datetime)) from d
