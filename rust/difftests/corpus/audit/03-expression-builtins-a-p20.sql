create table q(id int primary key, s varchar(20), d decimal(20,4), i int, f float, tm time, e enum('a,B','2'))
insert into q values(1,'a,B',-9999999999999999.9999,null,3.4e38,null,'a,B')
@select minute(s),hour(s),second(s),microsecond(s),time(s),unix_timestamp(d),bit_count(f),minute(f),hour(d),dayofweek(s),week(s),year(s),time_to_sec(s),quarter(s),extract(hour from s) from q
-- expect-diff: open audit finding
update q set i=minute(s)
-- expect-diff: open audit finding
update q set i=hour(s)
-- expect-diff: open audit finding
update q set i=second(s)
-- expect-diff: open audit finding
update q set i=microsecond(s)
update q set i=time_to_sec(s)
update q set i=dayofweek(s)
update q set i=year(s)
update q set i=extract(hour from s)
update q set i=extract(day_hour from s)
update q set tm=time(s)
update q set tm=cast(s as time)
update q set i=unix_timestamp(d)
update q set i=unix_timestamp(s)
-- expect-diff: open audit finding
update q set i=minute(e)
-- expect-diff: open audit finding
update q set i=minute(f)
-- expect-diff: open audit finding
update q set i=hour(d)
-- expect-diff: open audit finding
insert into q(id,i) values(2,minute('a,B'))
-- expect-diff: open audit finding
insert into q(id,i) values(2,hour('99999999'))
-- expect-diff: open audit finding
insert into q(id,i) select 3,minute(s) from q where id=1
insert into q(id,i) select 4,unix_timestamp(d) from q where id=1
-- expect-diff: open audit finding
delete from q where minute(s)=1
-- expect-diff: open audit finding
insert into q(id,i) values(7,bit_count(3.4e38))
-- expect-diff: open audit finding
insert into q(id,i) values(8,bit_count(1e19))
-- expect-diff: open audit finding
select id,i,tm from q
