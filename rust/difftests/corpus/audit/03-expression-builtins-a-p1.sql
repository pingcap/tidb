create table b(id int primary key, v varbinary(20), s varchar(20), c blob)
insert into b values(1,x'3132ff','12abc',x'2d3132ff'),(2,x'31322e35ff','12.5é',x'312e3565312020'),(3,x'32303234303232390061','2024-02-29é',x'ff32')
select id,cast(v as signed),cast(c as signed),cast(v as unsigned),cast(c as unsigned) from b
select id,v+0,c+0,v*1.0,c div 1 from b
select id,cast(v as decimal(10,2)),cast(c as decimal(10,2)),cast(v as double),cast(c as double) from b
select id,v|0,c|0,v&15,c<<1,~v from b
select id,cast(v as datetime),cast(v as date),cast(v as time),cast(v as json) from b
select id,if(v,1,2),v and 1,not v,abs(v),round(v),sqrt(v),conv(v,10,16),hex(conv(c,10,16)) from b
select id,left('abcdef',v),lpad('a',v,'b'),repeat('a',v),substring('abcdefghijklmnopq',v) from b
select id,cast(s as signed),cast(s as decimal(10,2)),s+0,cast(s as datetime) from b
select id,v=12,v>11.5,v<date'2024-01-01',v in(12,13),c between -13 and 5 from b
select id,year(v),date_add(v,interval 1 day),from_unixtime(v),sec_to_time(v),from_days(v),makedate(2024,v),period_add(v,1) from b
select x'3132ff'+0,cast(x'3132ff' as signed),'12'+x'ff',cast(_binary'12\0' as signed),_binary'12\0'+0
-- expect-diff: open audit finding
select id,format(v,2),bin(v),oct(v),char(v),elt(v,1,2),bit_count(v),inet_ntoa(v),format_bytes(v) from b
select id,mod(v,5),v%5,v/5,-v,truncate(v,1),greatest(v,3),least(v,3),interval(v,1,20),field(v,12,13) from b
-- expect-diff: open audit finding
select sum(v),avg(v),sum(c),max(v+0),bit_or(v) from b
update b set id=id+100 where v=12
insert into b(id,v) select cast(v as signed)+200,v from b where id=1
select id from b
