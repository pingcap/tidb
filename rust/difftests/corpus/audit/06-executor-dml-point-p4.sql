create table g(a int primary key, b int, c int as (a+b) virtual not null, d int as (b*2) stored, unique key(c))
insert into g(a,b) values(1,1),(2,2)
insert into g(a,b) values(3,null)
insert ignore into g(a,b) values(3,null)
show warnings
select * from g
update g set b=5 where a=3
update g set b=null where a=1
update ignore g set b=null where a=1
show warnings
select * from g
update g set a=10 where a=1
select * from g
insert into g(a,b) values(10,3) on duplicate key update b=9
select * from g
insert into g(a,b,c) values(11,3,default),(12,3,default) on duplicate key update c=default
insert into g(a,b,c) values(11,3,5)
insert into g(a,b,c) select 11,3,5
update g set c=5
-- expect-diff: open audit finding
update g set c=default
replace into g(a,b) values(20,-1)
select * from g
select row_count()
create table g2(a int, b int as (a+1) virtual, c int as (b+1) stored, d varchar(3) as (concat(a,'xx')) virtual, key(b), key((a+c)))
insert into g2(a) values(1),(22)
insert ignore into g2(a) values(1),(22),(2147483647)
show warnings
select * from g2
update g2 set a=33 where a=1
update ignore g2 set a=33 where a=1
show warnings
select * from g2
update g2 set a=a+1 where b=2 order by a limit 1
select * from g2 use index(b) where b>0
delete from g2 where b=3
select * from g2
admin check table g2
admin check table g
create table m1(id int primary key, v int)
create table m2(id int primary key, mid int, v int)
insert into m1 values(1,10),(2,20),(3,30)
insert into m2 values(1,1,100),(2,1,200),(3,2,300),(4,null,400)
update m1 join m2 on m1.id=m2.mid set m1.v=m1.v+1, m2.v=m1.v
select row_count()
select * from m1
select * from m2
update m1 left join m2 on m1.id=m2.mid set m1.v=0,m2.v=m2.v+1
select row_count()
select * from m1
select * from m2
update m1 a join m1 b on a.id=b.id set a.v=a.v+1,b.v=b.v+10
select row_count()
select * from m1
update m1 a join m1 b on a.id=b.id+1 set a.v=a.v+1,b.v=b.v+10
select row_count()
select * from m1
update m1 a, m1 b set a.id=5 where a.id=1 and b.id=1
update m1 a, m1 b set a.id=5,b.v=5 where a.id=1 and b.id=1
delete m1,m2 from m1 join m2 on m1.id=m2.mid where m1.id=1
select row_count()
select * from m1
select * from m2
delete a,a from m1 a join m2 b
delete a from m1 a, m1 b where a.id=b.id
select row_count()
update m2 set v=v+1 order by id desc limit 2
select * from m2
update m2, (select 1 as x) t set m2.v=t.x where m2.id=3
select * from m2
update m2 set id=id+1
update m2 set id=id+1 order by id desc
select * from m2
update ignore m2 set id=5
show warnings
select * from m2
update m2 set id=id where id=5
update m2 set mid='x' where id=5
update ignore m2 set mid='x' where id=5
show warnings
update m2 set mid=99999999999 where id=5
update ignore m2 set mid=99999999999
show warnings
update m2 set v=1/0
show warnings
select * from m2
insert into m1 values(1,2),(1,3)
insert ignore into m1 values(1,2),(1,3),(1,4)
show warnings
insert into m1 values(1,2) on duplicate key update v=values(v)+v, id=id+100
select * from m1
insert into m1 values(101,2),(101,3) on duplicate key update v=v+1
select * from m1
insert into m1 select id+100,v from m2 on duplicate key update m1.v=m2.v
select * from m1
insert into m1(id,v) values(1,1) as new on duplicate key update v=new.v+1
insert into m1(id,v) values(1,1) as new(x,y) on duplicate key update v=y+1
select * from m1
insert into m1 set id=9, v=id+1
insert into m1 set v=id+1, id=10
insert into m1 values(11,id+1)
select * from m1
