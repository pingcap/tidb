create sequence sq
-- expect-diff: open audit finding
select nextval('sq'),nextval('test.sq'),nextval(sq)
-- expect-diff: open audit finding
select nextval('test.sq.x')
-- expect-diff: open audit finding
select nextval('a.sq')
-- expect-diff: open audit finding
select nextval('.sq')
-- expect-diff: open audit finding
select nextval('sq.')
-- expect-diff: open audit finding
select nextval('')
-- expect-diff: open audit finding
select nextval(null)
-- expect-diff: open audit finding
select nextval('SQ'),lastval(sq),setval(sq,10),setval(sq,null),setval(sq,'20'),setval(sq,5),lastval('test.SQ'),nextval(sq)
-- expect-diff: open audit finding
select setval(sq,20.6),setval(sq,-1),setval('sq','x')
create table n(id int primary key,e enum('10','2','x'),st set('10','2'),b bit(12),d decimal(10,3),f float,dt datetime(3),tm time(2),j json,y year,u bigint unsigned,v varbinary(8),s varchar(200))
insert into n values(1,'10','2',5,1.5,1.5,'2024-01-01 01:02:03.456','10:11:12.34','{"a":1}',2020,18446744073709551615,x'ff41','')
-- expect-diff: open audit finding
insert into n values(1,'2','10',65,2.5,2.5,'2025-01-01 01:02:03.456','-10:11:12.34','[1]',1999,9223372036854775808,x'41ff','') on duplicate key update s=concat_ws('|',values(e),values(st),values(b),values(d),values(f),values(dt),values(tm),values(j),values(y),values(u))
-- expect-diff: open audit finding
select s from n
insert into n values(1,'2','10',65,2.5,2.5,'2025-01-01 01:02:03.456','-10:11:12.34','[1]',1999,9223372036854775808,x'41ff','') on duplicate key update s=concat_ws('|',values(d)+0,values(f)+0,values(dt)+0,values(tm)+0,values(j)+0,values(y)+0,values(u)+0,hex(values(v)))
-- expect-diff: open audit finding
select s from n
-- expect-diff: open audit finding
insert into n values(1,'2','10',65,2.5,2.5,'2025-01-01 01:02:03.456','-10:11:12.34','[1]',1999,9223372036854775808,x'41ff','') on duplicate key update s=values(e)+0
-- expect-diff: open audit finding
select s from n
insert into n values(1,'2','10',65,2.5,2.5,'2025-01-01 01:02:03.456','-10:11:12.34','[1]',1999,9223372036854775808,x'41ff','') on duplicate key update s=values(b)+0
select s from n
-- expect-diff: open audit finding
insert into n values(1,'2','10',65,2.5,2.5,'2025-01-01 01:02:03.456','-10:11:12.34','[1]',1999,9223372036854775808,x'41ff','') on duplicate key update s=values(st)+1,e=values(e),st=values(st),b=values(b),v=values(v)
-- expect-diff: open audit finding
select s,e,st,b+0,hex(v) from n
insert into n values(1,'2','10',65,2.5,2.5,'2025-01-01 01:02:03.456','-10:11:12.34','[1]',1999,9223372036854775808,x'41ff','') on duplicate key update d=values(e),f=values(b),y=values(st)
select d,f,y from n
-- expect-diff: open audit finding
insert into n values(1,'2','10',65,2.5,2.5,'2025-01-01 01:02:03.456','-10:11:12.34','[1]',1999,9223372036854775808,x'41ff','') on duplicate key update s=if(values(b)=65,'eq','ne'),d=values(e)='2',f=values(e)=2
-- expect-diff: open audit finding
select s,d,f from n
-- expect-diff: open audit finding
insert into n values(1,'2','10',65,2.5,2.5,'2025-01-01 01:02:03.456','-10:11:12.34','[1]',1999,9223372036854775808,x'41ff','') on duplicate key update s=concat_ws('|',ifnull(values(e),'q'),values(b) in (65,1),values(st) like '1%',length(values(b)),hex(values(b)),bit_count(values(b)),greatest(values(e),'1'))
-- expect-diff: open audit finding
select s from n
