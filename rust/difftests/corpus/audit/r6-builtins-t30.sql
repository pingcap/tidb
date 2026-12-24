create table t(id int primary key,s varchar(40),r varchar(40))
insert into t values(1,'2024-01-02 03:04:05.678',null)
set @a='2024-01-02 03:04:05.678',@b='2024-01-02',@n=1.5,@i=1,@j=20240102
select date_add('2024-01-02 03:04:05.678',interval 1 day),date_add(s,interval 1 day),date_add(@a,interval 1 day),date_add('2024-01-02',interval 1.5 second) from t
prepare s from 'select date_add(?,interval 1 day),date_sub(?,interval 1 day),adddate(?,1)'
execute s using @a,@a,@a
execute s using @a,@a,@a
execute s using @b,@b,@b
prepare s from 'select date_add(?,interval 1 day) from t'
execute s using @a
execute s using @b
execute s using @a
execute s using @j
prepare s from 'select date_add(?,interval ? second) from t'
execute s using @b,@n
execute s using @a,@i
execute s using @b,@i
prepare s from 'update t set r=date_add(?,interval 1 day)'
execute s using @a
select r from t
prepare s from 'select id from t where date_add(?,interval 1 day)="2024-01-03 03:04:05.678"'
execute s using @a
prepare s from 'select concat(date_add(?,interval 1 day)),addtime(?,?),timestamp(?),time(?),timediff(?,?),from_unixtime(?),sec_to_time(?),maketime(1,2,?),str_to_date(?,"%Y-%m-%d %H:%i:%s.%f"),timestampadd(second,1,?)'
set @t='01:02:03.4',@n2=1.25
execute s using @a,@a,@t,@a,@a,@a,@a,@n,@n,@n,@a,@a
execute s using @b,@b,@b,@b,@b,@b,@b,@i,@i,@i,@b,@b
execute s using @a,@a,@t,@a,@a,@a,@a,@n2,@n2,@n2,@a,@a
