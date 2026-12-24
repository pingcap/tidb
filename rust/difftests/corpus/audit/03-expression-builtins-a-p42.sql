create table z(id int primary key,en enum('2024-01-31','x','2024-02-29 10:11:12'),st set('2023-05-06','10:11:12'),a decimal(10,2),i int,s varchar(200))
insert into z values(1,1,1,-2.25,1,''),(2,3,2,-2.25,1,'')
@select date(en),year(en),to_days(en),dayname(en),date_format(en,'%Y/%m/%d'),timestampadd(day,1,en),timestampdiff(day,en,'2024-03-01'),extract(year from en),last_day(en),datediff(en,'2024-01-01'),weekday(en),unix_timestamp(en),timestamp(en),date_add(en,interval 1 day),cast(en as date),cast(en as datetime),hour(en),time(en),month(en),quarter(en),en='2024-01-31',en>date'2024-01-01' from z order by id
@update z set s=concat_ws('|',date(en),year(en),to_days(en),dayname(en),date_format(en,'%Y/%m/%d')) where id=1
select s from z where id=1
@update z set s=concat_ws('|',timestampadd(day,1,en),timestampdiff(day,en,'2024-03-01'),extract(year from en),last_day(en),datediff(en,'2024-01-01'),weekday(en)) where id=1
select s from z where id=1
@update z set s=concat_ws('|',unix_timestamp(en),timestamp(en),cast(en as date),cast(en as datetime),month(en),quarter(en),yearweek(en),week(en),dayofyear(en),dayofmonth(en),weekofyear(en),monthname(en),to_seconds(en)) where id=1
select s from z where id=1
@update z set s=concat_ws('|',date_add(en,interval 1 day),date_sub(en,interval 1 month)) where id=1
select s from z where id=1
@update z set s=concat_ws('|',date(st),year(st),cast(st as date),to_days(st)) where id=1
select s from z where id=1
@update z set s=concat_ws('|',hour(st),time(st),cast(st as time),addtime(st,'1:0:0'),time_to_sec(st),timediff(st,'1:0:0'),time_format(st,'%H-%i')) where id=2
select s from z where id=2
@update z set s='hit' where to_days(en)=739281
select id,s from z order by id
@delete from z where year(en)=2024
select count(*) from z
insert into z values(3,1,1,-2.25,1,''),(4,1,1,2,1,'')
@update z set s=field(1,'1','a') where id=3
@update z set s=field(1.5,'1.5','a') where id=3
@update z set s=field(i,'1','a') where id=3
@update z set s=field(i,'a','1') where id=3
@update z set s=field('1',1,s) where id=3
@update z set s=interval(i,'5','a') where id=3
@update z set s=(i in ('1','a')) where id=3
@update z set s=greatest(i,'1','a') where id=3
@update z set s=concat('a',sec_to_time(from_unixtime(a))) where id=3
@update z set s=from_unixtime(a) where id=3
@update z set s=sec_to_time(from_unixtime(a)) where id=3
@update z set s=hour(from_unixtime(a)) where id=3
@update z set s=concat('[',ifnull(from_unixtime(a),'n'),']') where id=3
select s from z where id=3
@update z set s=from_unixtime(a)+1 where id=3
@update z set s=cast(from_unixtime(a) as signed) where id=3
@select sec_to_time(from_unixtime(a)),from_unixtime(a)+1 from z where id=3
