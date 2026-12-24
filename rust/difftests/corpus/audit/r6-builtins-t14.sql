set sql_mode='strict_trans_tables'
create table z(id int primary key, d datetime(6), d0 datetime, dc decimal(20,8), f double, s varchar(40), t time(3), r varchar(60), rt time(6), n int not null default 7)
insert into z(id,d,d0,dc,f,s,t) values(1,'0000-00-00 00:00:00','0000-00-00 00:00:00',59.9999999,59.9999999,'2024-02-29x','10:00:00.5')
insert into z(id,d,d0,dc,f,s,t) values(1,null,null,59.9999999,59.9999999,'2024-02-29x','10:00:00.5')
insert into z(id,d,d0,dc,f,s,t) values(2,'2024-01-01 00:00:00.5','2024-01-01 00:00:00',59.9999996,3599.9999999,'2024-02-29','10:00:00.5')
select id,from_unixtime(dc,'%s%'),from_unixtime(0,'100%'),timediff(t,t),timediff('1:2:3.5','1:2:3.5'),timediff(d,d),sec_to_time(dc),sec_to_time(59.9999999),sec_to_time(f),maketime(1,2,dc),maketime(1,2,59.9999999) from z
select from_unixtime(0,'100%'),timediff('1:2:3.5','1:2:3.5'),sec_to_time(59.9999999),sec_to_time(59.9999999e0),maketime(1,2,59.9999999),sec_to_time('59.9999999'),maketime('1','2','59.9999999')
update z set r=from_unixtime(dc,'%s%')
select id,r from z
update z set r=timediff(t,t)
select id,r from z
update z set r=sec_to_time(dc)
select id,r from z
update z set r=sec_to_time(f)
select id,r from z
update z set r=maketime(1,2,dc)
select id,r from z
update z set r=maketime(1,2,f)
select id,r from z
update z set rt=sec_to_time(dc)
select id,rt from z
update z set r=unix_timestamp(d)
select id,r from z
update z set r=unix_timestamp(s) where id=1
select id,r from z
update z set r=timestamp(s) where id=1
select id,r from z
insert into z(id,r) values(5,sec_to_time(59.9999999)),(6,from_unixtime(0,'100%')),(7,unix_timestamp('2024-02-29x'))
insert into z(id,r) values(5,sec_to_time(59.9999999)),(6,from_unixtime(0,'100%'))
select id,r from z
set sql_mode=''
insert into z(id,d) values(9,'0000-00-00 00:00:00')
update z set r=unix_timestamp(d) where id=9
select unix_timestamp(d),unix_timestamp(d0) from z where id=9
select id,r from z where id=9
select unix_timestamp('0000-00-00 00:00:00.5'),unix_timestamp('0000-00-00'),unix_timestamp(cast('0000-00-00' as datetime(3)))
select sec_to_time(59.9999995),sec_to_time(59.9999994),sec_to_time(-59.9999999),sec_to_time(3020399.9999999),sec_to_time(59.99999949999),maketime(838,59,59.9999999),maketime(-1,59,59.9999999)
select timestampadd(hour,20240229,'2024-01-01')
select timestampadd(hour,2562048,'2024-01-01'),timestampadd(second,9223372037,'2024-01-01'),timestampadd(minute,153722868,'2024-01-01'),timestampadd(microsecond,9223372036854776,'2024-01-01')
