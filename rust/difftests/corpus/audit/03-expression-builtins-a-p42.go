-- gorun 2d5f0e4a879e
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date(en),year(en),to_days(en),dayname(en),date_format(en,'%Y/%m/%d'),timestampadd(day,1,en),timestampdiff(day,en,'2024-03-01'),extract(year from en),last_day(en),datediff(en,'2024-01-01'),weekday(en),unix_timestamp(en),timestamp(en),date_add(en,interval 1 day),cast(en as date),cast(en as datetime),hour(en),time(en),month(en),quarter(en),en='2024-01-31',en>date'2024-01-01' from z order by id"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=concat_ws('|',date(en),year(en),to_days(en),dayname(en),date_format(en,'%Y/%m/%d')) where id=1"
RS:
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=concat_ws('|',timestampadd(day,1,en),timestampdiff(day,en,'2024-03-01'),extract(year from en),last_day(en),datediff(en,'2024-01-01'),weekday(en)) where id=1"
RS:
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=concat_ws('|',unix_timestamp(en),timestamp(en),cast(en as date),cast(en as datetime),month(en),quarter(en),yearweek(en),week(en),dayofyear(en),dayofmonth(en),weekofyear(en),monthname(en),to_seconds(en)) where id=1"
RS:
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=concat_ws('|',date_add(en,interval 1 day),date_sub(en,interval 1 month)) where id=1"
RS:
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=concat_ws('|',date(st),year(st),cast(st as date),to_days(st)) where id=1"
RS:
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=concat_ws('|',hour(st),time(st),cast(st as time),addtime(st,'1:0:0'),time_to_sec(st),timediff(st,'1:0:0'),time_format(st,'%H-%i')) where id=2"
RS:
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s='hit' where to_days(en)=739281"
RS:1|;2|
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@delete from z where year(en)=2024"
RS:2
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=field(1,'1','a') where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=field(1.5,'1.5','a') where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=field(i,'1','a') where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=field(i,'a','1') where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=field('1',1,s) where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=interval(i,'5','a') where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=(i in ('1','a')) where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=greatest(i,'1','a') where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=concat('a',sec_to_time(from_unixtime(a))) where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=from_unixtime(a) where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=sec_to_time(from_unixtime(a)) where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=hour(from_unixtime(a)) where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=concat('[',ifnull(from_unixtime(a),'n'),']') where id=3"
RS:
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=from_unixtime(a)+1 where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@update z set s=cast(from_unixtime(a) as signed) where id=3"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select sec_to_time(from_unixtime(a)),from_unixtime(a)+1 from z where id=3"
