create table n(id int primary key,e enum('10','2','x'),st set('10','2'),b bit(16),v varbinary(8),c int)
insert into n values(1,'10','10',5,'2',1),(2,'x','2',1023,x'31ff',1)
-- expect-diff: open audit finding
select elt(1,e)|0 from n
-- expect-diff: open audit finding
select cast(elt(1,e) as signed) from n
select cast(elt(2,'5',st) as unsigned) from n
select id from n where elt(1,e) & 1
select elt(1,e)+0 from n
update n set c=elt(1,e)|0
-- expect-diff: open audit finding
insert into n(id,c) select id+5,cast(elt(1,e) as signed) from n
select id,c from n order by id
-- expect-diff: open audit finding
select 1<<elt(1,e) from n
select elt(1,b)|0 from n
-- expect-diff: open audit finding
select sum(v) from n
select sum(b) from n
-- expect-diff: open audit finding
select sum(if(1,b,'5')) from n
-- expect-diff: open audit finding
select id from n where v
-- expect-diff: open audit finding
select id from n where if(1,b,'5')
-- expect-diff: open audit finding
select id from n where v and 1
-- expect-diff: open audit finding
select avg(v),max(v+0) from n
select id from n where not v
select id,v and 1,v or 0,not v,v xor 1,if(v,1,2),v is true from n
select id,case when v then 1 else 2 end from n
-- expect-diff: open audit finding
delete from n where v
select count(*) from n
