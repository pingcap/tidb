create table a(x int primary key, y int, z varchar(20), g int as (y+1) stored, h int as (g*2) virtual, ts timestamp null default null on update current_timestamp)
create table b(x int primary key, y int, w varchar(20))
insert into a(x,y,z) values(1,1,'a'),(2,2,'b')
insert into b values(1,10,'p'),(2,20,'q'),(3,30,'r')
insert into a(x,y) select x,y from b on duplicate key update y=b.y+100
select x,y,z,g,h,ts is null from a order by x
insert into a(x,y) select x,y from b on duplicate key update z=w
select x,y,z,g,h from a order by x
insert into a(x,y) select x,y from b on duplicate key update z=b.w
-- expect-diff: open audit finding
insert into a(x,y) select x,y from b on duplicate key update z=test.b.w
insert into a(x,y) select x,y from b c on duplicate key update z=c.w
insert into a(x,y) select x,y from b c on duplicate key update z=b.w
-- expect-diff: open audit finding
insert into a(x,y) select x,y from b c on duplicate key update z=concat(c.w,w,z)
-- expect-diff: open audit finding
select x,y,z,g,h from a order by x
insert into a(x,y) select x,y from b group by x,y on duplicate key update z=w
insert into a(x,y) select x,max(y) from b group by x on duplicate key update z=b.w
insert into a(x,y) select x,y from b group by x,y on duplicate key update a.y=b.y
insert into a(x,y) select * from (select x,y from b) d on duplicate key update a.y=d.y+1
insert into a(x,y) select * from b on duplicate key update z=w
insert into a(x,y) select x,y k from b on duplicate key update a.y=k
insert into a(x,y) select x,y from b on duplicate key update y=values(y)+a.y
-- expect-diff: open audit finding
select x,y,z,g,h from a order by x
insert into a(x,y) select x,y from b on duplicate key update nosuch=1
insert into a(x,y) select x,y from b on duplicate key update z=nosuch
insert into a(x,y) select x,y from b on duplicate key update g=1
insert into a(x,y) select x,y from b on duplicate key update g=default
insert into a(x,y) select x,y from b union select 1,2 on duplicate key update a.y=b.y
insert into a(x,y) select x,y from b union select 4,2 on duplicate key update a.y=values(y)
insert into a(x,y) select distinct x,y from b on duplicate key update z=w
insert into a(x,y) select x,y from b order by x limit 2 on duplicate key update z=w
insert into a(x,y) select b.x,c.y from b join b c on b.x=c.x on duplicate key update z=concat(b.w,c.w)
select x,y,z,g,h from a order by x
insert into a(x,y) select b.x,c.y from b join b c on b.x=c.x on duplicate key update z=w
insert into a(x,y) select x,y from b on duplicate key update a.y=(select max(y) from b)
-- expect-diff: open audit finding
insert into a(x,y) select x,y from b on duplicate key update a.y=(select max(y) from b c where c.x=a.x)
-- expect-diff: open audit finding
insert into a(x,y) select x,y from b on duplicate key update a.y=(select max(y) from b c where c.x=b.x)+1
select x,y,z,g,h from a order by x
insert into a(x,y) select row_number() over (order by x),y from b on duplicate key update z=w
insert into a(y,x) select y,x from b on duplicate key update z=concat(x,'-',a.x,'-',b.x)
insert into a(y,x) select y,x from b on duplicate key update z=concat(a.x,'-',b.x)
select x,y,z,g,h from a order by x
insert into a(x,y,z) values(1,5,'k') on duplicate key update y=y+1, z=concat(y,values(z),g,h)
select x,y,z,g,h from a where x=1
insert into a(x,y,z) values(1,5,'k') as new on duplicate key update y=new.y
insert into a(x,y,z) values(1,5,'k') as new(m,n,o) on duplicate key update y=n+1
insert into a(x,y,z) values(1,5,'k'),(2,6,'l') on duplicate key update y=if(values(y)+y>1,y+values(y)+1,y+values(y)+2), z=concat(if(y+values(y)>1,y+values(y),0),if(y+values(y)>1,y+values(y),0))
select x,y,z,g,h from a order by x
insert into a(x,y,z) values(1,5,'k'),(2,6,'l') on duplicate key update y=y+1, z=concat(y+1,y+1,y+1,y+1,y+1,y+1,y+1,y+1)
select x,y,z,g,h from a order by x
insert into a(x,y,z) values(1,5,'k'),(2,6,'l') on duplicate key update y=(@r:=ifnull(@r,0)+1)+(@r:=ifnull(@r,0)+1)+(@r:=ifnull(@r,0)+1), z=concat(@r,@r,@r+1,@r+1)
select x,y,z,g,h,@r from a order by x
insert into a(x,y,z) values(1,5,'k'),(2,6,'l') on duplicate key update y=abs(y)+abs(y)+abs(y)+abs(y)+abs(y), z=concat(abs(y),abs(y),abs(y)), y=abs(y)+1
select x,y,z,g,h from a order by x
insert into a(x,y,z) values(1,5,'k'),(2,6,'l') on duplicate key update z=concat(g,h,g+1,g+1,h+1,h+1), y=y+1, z=concat(z,g+1,g+1,h+1,h+1)
select x,y,z,g,h from a order by x
prepare s from 'insert into a(x,y,z) values(?,?,?) on duplicate key update y=y+?+?+?+?, z=concat(y+?,y+?,y+1,y+1,values(z))'
set @a=1,@b=2,@c='q'
execute s using @a,@b,@c,@b,@b,@b,@b,@a,@b
select x,y,z,g,h from a order by x
set @b=3
execute s using @a,@b,@c,@b,@b,@b,@b,@a,@b
select x,y,z,g,h from a order by x
prepare s2 from 'insert into a(x,y) select x,y from b where x>? on duplicate key update z=concat(w,?)'
execute s2 using @a,@c
execute s2 using @a,@c
select x,y,z,g,h from a order by x
insert into a(x,g) values(1,2)
insert into a(x,g) values(1,default)
insert into a(x,g) values(11,default)
insert into a select * from a
insert into a(x,g) select 1,2
insert into a(x,y) select 1
insert into a(x,y) values(1)
insert into a(x,y) values(1,2),(3)
insert into a(x,x) values(1,2)
insert into a(nosuch) values(1)
insert into a(b.x) values(1)
insert into a(a.x) values(21)
insert into a(test2.a.x) values(1)
insert into a set x=22, y=x+1
insert into a set y=x+1, x=23
insert into a(x,y,z) values(24,y,z)
insert into a(x,y,z) values(25,default(x),z)
insert into a(x,y,z) values(25,default(y),default(z))
insert into a(x,y) values(26,(select max(x) from a))
insert into a(x,y) values(27,(select y from b where b.x=a.x))
insert into a(x,y) values(28,x+1)
insert into a(y,x) values(x+1,29)
insert into a values()
insert into a() values()
insert into b values(4,5,'z',1)
insert into a(x) values(null)
select x,y,z,g,h from a order by x
insert ignore into a(x,y) values(1,'a'),(31,'b'),(null,3)
show warnings
replace into a(x,y) select x,y from b
replace into a(x,y) values(1,y+1)
replace into a set x=1,y=x+5
insert into a partition(p0)(x) values(1)
insert into a(_tidb_rowid,x) values(1,2)
insert into b table b
-- expect-diff: open audit finding
insert into b values row(5,6,'a')
insert into b with c as (select 7,8,'x') select * from c
with c as (select 7,8,'x') insert into b select * from c
-- expect-diff: open audit finding
insert into b (with c as (select 8,8,'x') select * from c)
insert into b (select 9,8,'x') on duplicate key update y=1
select x,y,z,g,h from a order by x
select * from b order by x
