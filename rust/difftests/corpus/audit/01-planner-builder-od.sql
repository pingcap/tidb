create table a(x int primary key, y int, z varchar(40))
create table b(x int primary key, y int, w varchar(20), v int)
create table e(x int primary key, w varchar(20), v int)
insert into a values(1,1,'a'),(2,2,'b')
insert into b values(1,10,'p',5),(2,20,'q',6)
insert into e values(1,'E1',50),(2,'E2',60)
-- expect-diff: open audit finding
insert into a(x,y) select x,y from b on duplicate key update z=concat(b.w,w)
-- expect-diff: open audit finding
insert into a(x,y) select x,y from b on duplicate key update z=concat(w,b.w)
-- expect-diff: open audit finding
insert into a(x,y) select x,y from b on duplicate key update z=w, y=length(b.w)
insert into a(x,y) select x,y from b on duplicate key update z=b.w, y=b.v
insert into a(x,y) select x,y from b on duplicate key update z=concat(b.w,b.w)
-- expect-diff: open audit finding
insert into a(x,y) select x,y from b on duplicate key update z=concat(W,b.w,B.W)
insert into a(x,y) select x,y from b on duplicate key update y=b.y+values(y)
insert into a(x,y) select b.x,b.y from b join e on b.x=e.x on duplicate key update z=concat(b.w,e.w)
insert into a(x,y) select b.x,b.y from b join e on b.x=e.x on duplicate key update z=concat(b.w,e.w), y=e.v+b.v
insert into a(x,y) select b.x,b.y from b join e on b.x=e.x on duplicate key update y=v
insert into a(x,y) select b.x,b.y from b join e using(x) on duplicate key update z=e.w
insert into a(x,y) select x,b.y from b join e using(x) on duplicate key update z=concat(e.w,b.x,e.x)
insert into a(x,y) select x,y as k from b on duplicate key update a.y=b.y+1
insert into a(x,y) select x,y+1 as w from b on duplicate key update z=w
insert into a(x,y) select x,y+1 as w from b on duplicate key update z=b.w
insert into a(x,y) select x,y as w from b on duplicate key update z=w
insert into a(x,y) select x,v from b on duplicate key update a.y=v+1
insert into a(x,y) select x,v from b on duplicate key update a.y=b.v+1, z=v
insert into a(x,y) select b.x,b.v from b on duplicate key update a.y=b.v+1, z=v
insert into a(x,y) select b.x,b.v from b on duplicate key update a.y=v+b.v
insert into a(x,y) select x,1 from b on duplicate key update a.y=b.y, z=y
select * from a order by x
insert into a(x,y) select x,1 from b where w like 'p%' order by w limit 1 on duplicate key update a.y=b.y, z=w
insert into a(x,y) select x,1 from (select x, w from b) d on duplicate key update z=w
insert into a(x,y) select x,1 from (select x, w from b) d on duplicate key update z=d.w
-- expect-diff: open audit finding
insert into a(x,y) select x,1 from (select x, w from b) d on duplicate key update z=concat(d.w,w)
-- expect-diff: open audit finding
insert into a select x,y,w from b on duplicate key update z=concat(b.w,b.v), y=v
-- expect-diff: open audit finding
insert into a select x+0,y,w from b on duplicate key update z=concat(b.x,b.v), y=v
-- expect-diff: open audit finding
select * from a order by x
insert into a select x,y,w from b on duplicate key update z=(select max(w) from e)
insert into a select x,y,w from b on duplicate key update z=if(b.v>5,w,'none')
-- expect-diff: open audit finding
insert into a(x) select x from b on duplicate key update z=if(b.v>5,w,'none'), y=case when w='p' then b.v else v end
-- expect-diff: open audit finding
select * from a order by x
