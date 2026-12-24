create table n(id int primary key, a varchar(20), s varchar(20), n int, u bigint unsigned, r varchar(200))
insert into n values(1,null,'x',5,18446744073709551615,null),(2,'abcabc','2',2,9223372036854775808,null)
-- expect-diff: open audit finding
update n set r=concat(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=concat_ws(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=replace(a,cast(s as signed),'q') where id=1
-- expect-diff: open audit finding
update n set r=lpad(a,cast(s as signed),'q') where id=1
-- expect-diff: open audit finding
update n set r=insert(a,cast(s as signed),1,'q') where id=1
-- expect-diff: open audit finding
update n set r=locate(a,'x',cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=substring_index(a,'x',cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=strcmp(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=make_set(1,'a',cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=elt(1,'a',cast(s as signed)) where id=1
update n set r=field('x',a,'x',cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=export_set(1,a,cast(s as signed),'q') where id=1
update n set r=substr(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=repeat(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=left(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=find_in_set(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=format(a,cast(s as signed)) where id=1
update n set r=trim(a from cast(s as signed)) where id=1
update n set r=trim(leading cast(s as signed) from a) where id=1
-- expect-diff: open audit finding
update n set r=translate(a,'x',cast(s as signed)) where id=1
update n set r=conv(a,cast(s as signed),1) where id=1
update n set r=mod(a,cast(s as signed)) where id=1
update n set r=round(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=truncate(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=pow(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=log(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=atan2(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=sha2(a,cast(s as signed)) where id=1
update n set r=aes_encrypt(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=encode(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=date_format(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=makedate(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=maketime(a,cast(s as signed),1) where id=1
-- expect-diff: open audit finding
update n set r=period_add(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=datediff(a,cast(s as date)) where id=1
-- expect-diff: open audit finding
update n set r=timestampdiff(day,a,cast(s as date)) where id=1
-- expect-diff: open audit finding
update n set r=addtime(a,cast(s as time)) where id=1
-- expect-diff: open audit finding
update n set r=str_to_date(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=week(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=greatest(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=least(5,a,cast(s as signed)) where id=1
update n set r=nullif(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=bin_to_uuid(a,cast(s as signed)) where id=1
update n set r=json_extract(a,cast(s as signed)) where id=1
update n set r=regexp_like(a,cast(s as signed)) where id=1
update n set r=regexp_substr(a,cast(s as signed)) where id=1
update n set r=regexp_replace(a,'x',cast(s as signed)) where id=1
update n set r=a like cast(s as signed) where id=1
update n set r=a+cast(s as signed) where id=1
update n set r=a between 1 and cast(s as signed) where id=1
update n set r=a in (1,cast(s as signed)) where id=1
update n set r=5 in (5,cast(s as signed)) where id=1
update n set r=5&a&cast(s as signed) where id=1
update n set r=a<<cast(s as signed) where id=1
update n set r=a div cast(s as signed) where id=1
update n set r=interval(5,1,9,cast(s as signed)) where id=1
update n set r=coalesce(a,1,cast(s as signed)) where id=1
update n set r=from_unixtime(a,cast(s as signed)) where id=1
update n set r=convert_tz(a,'+00:00',cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=json_object('a',1,a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=json_set(a,'$.a',cast(s as signed)) where id=1
update n set r=sec_to_time(a) where id=1
-- expect-diff: open audit finding
update n set r=time_format(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=subtime(a,cast(s as signed)) where id=1
-- expect-diff: open audit finding
update n set r=yearweek(a,cast(s as signed)) where id=1
update n set r=date_add(a,interval cast(s as signed) day) where id=1
update n set r=inet_aton(a) where id=1
-- expect-diff: open audit finding
update n set r=decode(a,cast(s as signed)) where id=1
update n set r=left('abc',u)
select id,r from n
update n set r=right('abc',u)
select id,r from n
update n set r=substr('abc',u)
select id,r from n
update n set r=substr('abc',1,u)
select id,r from n
update n set r=substring_index('a.b.c','.',u)
select id,r from n
update n set r=insert('abc',u,1,'zz')
select id,r from n
update n set r=insert('abc',1,u,'zz')
select id,r from n
update n set r=lpad('abc',u,'zz')
select id,r from n
update n set r=repeat('abc',u)
select id,r from n
update n set r=space(u)
select id,length(r) from n
update n set r=locate('b','abc',u)
select id,r from n
update n set r=elt(u,'b','abc')
select id,r from n
update n set r=make_set(u,'b','abc')
select id,r from n
update n set r=export_set(u,'b','abc','',3)
select id,r from n
update n set r=export_set(1,'b','a','',u)
select id,length(r) from n
update n set r=format(1.234,u)
select id,r from n
update n set r=bin(u)
select id,r from n
update n set r=hex(u)
select id,r from n
update n set r=oct(u)
select id,r from n
update n set r=conv(u,10,16)
select id,r from n
update n set r=round(125.5,u)
select id,r from n
update n set r=round(u,-19)
select id,r from n
update n set r=truncate(u,-1)
select id,r from n
-- expect-diff: open audit finding
update n set r=char(u)
select id,hex(r) from n
select left('abc',u),right('abc',u),substr('abc',u),substr('abc',1,u),substring_index('a.b.c','.',u),insert('abc',u,1,'zz'),insert('abc',1,u,'zz'),lpad('abc',u,'zz'),locate('b','abc',u),elt(u,'b','abc') from n
