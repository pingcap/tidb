create table n(id int primary key, a varchar(20), s varchar(20), d datetime, t time, r varchar(200), i int, f double)
insert into n values(1,null,'x',null,null,null,null,null),(2,'10','2',now(),'1:1:1',null,5,1.5)
select sec_to_time(null)
select sec_to_time(a),sec_to_time(i),sec_to_time(f) from n where id=1
update n set t=sec_to_time(a) where id=1
update n set r=sec_to_time(i) where id=1
update n set r=sec_to_time(f) where id=1
update n set t=sec_to_time(nullif(1,1)) where id=1
insert into n(id,t) values (5,sec_to_time(null))
insert into n(id,t) values (6,sec_to_time(nullif(1,1)))
insert into n(id,t) select 7,sec_to_time(a) from n where id=1
delete from n where sec_to_time(a) is null and id=1
select id,t,r from n
delete from n where id>4
insert ignore into n(id) values(1)
update n set r=time(a) where id=1
update n set r=timediff(a,a) where id=1
update n set r=maketime(a,1,1) where id=1
update n set r=addtime(t,t) where id=1
update n set r=utc_time(3) where id=1
update n set r=last_day(a) where id=1
update n set r=dayname(a) where id=1
update n set r=monthname(a) where id=1
update n set r=timestamp(a) where id=1
update n set r=timestamp(a,a) where id=1
update n set r=microsecond(a) where id=1
update n set r=hour(a) where id=1
update n set r=time_to_sec(a) where id=1
update n set r=to_days(a) where id=1
update n set r=to_seconds(a) where id=1
update n set r=unix_timestamp(a) where id=1
update n set r=unix_timestamp(d) where id=1
update n set r=from_days(a) where id=1
update n set r=dayofyear(a) where id=1
update n set r=quarter(a) where id=1
update n set r=weekofyear(a) where id=1
update n set r=extract(day from a) where id=1
update n set r=extract(hour_second from a) where id=1
update n set r=extract(day_second from a) where id=1
update n set r=get_format(date,a) where id=1
update n set r=timestampadd(day,a,a) where id=1
update n set r=cast(a as time) where id=1
update n set r=cast(a as datetime) where id=1
update n set r=cast(a as json) where id=1
update n set r=cast(i as time) where id=1
update n set r=cast(f as datetime) where id=1
create sequence sq
update n set r=elt(1,'a',nextval(sq)) where id=1
update n set r=concat(a,nextval(sq)) where id=1
-- expect-diff: open audit finding
select nextval(sq)
-- expect-diff: open audit finding
select elt(1,'a',nextval(sq)),nextval(sq)
insert into n(id,r) values(9,elt(1,'a',nextval(sq)))
-- expect-diff: open audit finding
select lastval(sq)
-- expect-diff: open audit finding
insert into n(id,r) values(10,elt(1,'a',cast('x' as signed)))
-- expect-diff: open audit finding
insert into n(id,r) values(11,concat(null,cast('x' as signed)))
-- expect-diff: open audit finding
insert into n(id,r) values(12,make_set(1,'a',cast('x' as signed)))
create table g(a varchar(10), b varchar(10), c varchar(20) as (concat(a, cast(b as signed))) stored)
-- expect-diff: open audit finding
insert into g(a,b) values(null,'x')
create table g2(a varchar(10), b varchar(10), check (date_format(a, cast(b as signed)) is null))
insert into g2(a,b) values(null,'x')
delete from n where concat(a,cast(s as signed)) is null and id=1
