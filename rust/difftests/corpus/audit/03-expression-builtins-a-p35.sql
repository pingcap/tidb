set @a='2024-00-00',@b='2024-01-31 10:11:12.345678',@c='abc',@n=1.5,@h='12:34:56.789',@i=3,@w=1234567890123456789,@big=repeat('a',300)
create table z(id int primary key,d date,s varchar(100),dt datetime(6),b blob)
insert into z values(1,'2024-01-31','x','2024-01-31 10:11:12.345678',null)
prepare p1 from 'select year(?),month(?),day(?),to_days(?),concat(date(?),1),datediff(?,?),date_format(?,\'%Y-%m\'),timestampdiff(day,?,?)'
-- expect-diff: open audit finding
execute p1 using @a,@a,@a,@a,@b,@b,@a,@a,@b,@a
prepare p2 from 'select concat(cast(? as datetime)),concat(cast(? as datetime(3))),concat(cast(? as time)),concat(cast(? as date)),concat(cast(? as char(2))),concat(cast(? as decimal(3,1))),concat(cast(? as time(1)))'
execute p2 using @b,@b,@h,@b,@c,@n,@h
prepare p3 from 'select concat(?+?),concat(?*?),concat(?/?),concat(round(?,1)),concat(truncate(?,0)),concat(-?),concat(abs(?)),concat(greatest(?,?)),concat(ifnull(?,?)),concat(coalesce(?,?)),concat(if(?,?,?)),concat(mod(?,?))'
execute p3 using @n,@i,@n,@n,@n,@i,@n,@n,@n,@n,@n,@i,@i,@n,@i,@n,@i,@i,@n,@i,@n
prepare p4 from 'select length(concat(upper(?),lower(?))),length(concat(repeat(?,2),?)),length(concat(replace(?,?,?),?)),length(concat(hex(?))),length(concat(md5(?))),length(concat(insert(?,1,0,?))),length(concat(lpad(?,400,?)))'
execute p4 using @big,@big,@big,@big,@big,@c,@big,@big,@big,@big,@big,@big,@big,@big
prepare p5 from 'update z set s=to_days(?),b=concat(compress(?),1) where id=1'
execute p5 using @a,@c
select s,length(b) from z
prepare p6 from 'select concat(inet6_aton(?))=inet6_aton(?),concat(uuid_to_bin(?))=uuid_to_bin(?),concat(char(?)),concat(bin(?)),concat(oct(?)),concat(conv(?,10,2)),concat(sha2(?,512))=sha2(?,512),concat(soundex(?)),concat(quote(?)),concat(format(?,2)),concat(to_base64(?)),concat(sec_to_time(?)),concat(maketime(?,?,?)),concat(makedate(?,?)),concat(from_unixtime(?)),concat(from_days(?)),concat(dayname(?)),concat(addtime(?,?)),concat(timediff(?,?)),concat(str_to_date(?,?)),concat(json_extract(?,?)),concat(field(?,?)),concat(bit_count(?)),concat(crc32(?)),concat(ascii(?)),concat(strcmp(?,?)),concat(interval(?,?)),concat(pow(?,?)),concat(exp(?)),concat(sqrt(?)),concat(ceil(?)),concat(floor(?))'
set @ip='1.2.3.4',@u='6ccd780c-baba-1026-9564-5b8c656024db',@j='{"a":1}',@p='$.a',@f='%Y-%m-%d %H:%i:%s.%f',@day=739000,@ts=1706666666.5
execute p6 using @ip,@ip,@u,@u,@i,@w,@w,@w,@c,@c,@c,@c,@n,@c,@n,@i,@i,@n,@i,@i,@ts,@day,@b,@b,@h,@h,@h,@b,@f,@j,@p,@c,@c,@w,@c,@c,@c,@c,@i,@i,@n,@n,@n,@n,@n,@n
