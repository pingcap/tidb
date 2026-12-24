create table s(id int primary key clustered, a int, b int, unique key uk((tidb_shard(a)),a), unique key uk2((tidb_shard(a)),a,b))
insert into s values(1,1,1),(2,2,2),(3,3,3),(4,null,4),(5,5,null),(6,6,6)
select * from s where a=1
select * from s where a in (1,3,null)
select * from s where a=1 or a=3
select * from s where a=1 and b=1 or a=3 and b=4
select * from s where a in (1,2) and b=2
select * from s where a in (1,2) and b=3
select * from s where a in (1,2) and b>1
select * from s where a<=>null
select * from s where a is null
select * from s where a=1 or b=3
select * from s where a='2'
select * from s where a=2.0
select * from s where a=2.5
select * from s where a in ('1','x')
select * from s where a=1 and a=2
select * from s where a=1 and a=1
select * from s where not(a<>3)
select * from s where a=1 or a=3 or id=6
select * from s use index(uk) where a in (1,2) and b=2
select * from s use index(uk2) where a in (1,2) and b=2
select * from s use index(uk2) where a=2 and b in (2,3)
select * from s use index(uk2) where a=2 and b=2
select * from s use index(uk2) where a=2 and b=3
update s set b=9 where a=6
delete from s where a in (2,3) and b=3
select * from s
prepare p from 'select * from s where a=?'
set @x=1
-- expect-diff: open audit finding
execute p using @x
set @x=6
-- expect-diff: open audit finding
execute p using @x
set @x=5
-- expect-diff: open audit finding
execute p using @x
prepare q from 'select * from s where a in (?,?) and b=?'
set @x=1,@y=6,@z=9
execute q using @x,@y,@z
set @x=5,@y=1,@z=1
execute q using @x,@y,@z
explain format='brief' select * from s where a=1
explain format='brief' select * from s where a in (1,2) and b=2
create table s2(a varchar(20) collate utf8mb4_general_ci, b int)
create table d(id int primary key,a int,b int,c varchar(20))
insert into d values(1,1,1,'x')
insert into d values(1,2,3,'y') on duplicate key update a=values(a)+a,b=a,c=concat(c,values(c))
-- expect-diff: open audit finding
insert into d select id,a+1,b,c from d on duplicate key update a=values(a)*10,c=concat(d.c,values(c),d.a)
insert into d select id,sum(a),max(b),'q' from d group by id on duplicate key update a=sum(a)+1,c=trim(both 'x' from c)
insert into d select id,count(*),max(b),'q' from d group by id on duplicate key update a=count(*)+values(a),b=max(d.b)
select * from d
insert into d select id,a,b,c from (select id,a,b,c from d) z on duplicate key update b=z.a+d.b+z.b,c=z.c
select * from d
insert into d select 1,1,1,weight_string('ab' as char(3)) on duplicate key update c=hex(weight_string('ab' as char(3)))
select * from d
-- expect-diff: open audit finding
insert into d select id,a,b,c from d group by id,a,b,c on duplicate key update b=d.a+100
insert into d(id,a) select d1.id,d1.a+d2.a from d d1 join d d2 on duplicate key update b=d1.a+d2.b
insert into d(id,a) select d1.id,d1.a+d2.a from d d1 join d d2 on duplicate key update b=d3.a
insert into d(id,a) select id,row_number() over(order by id) from d on duplicate key update a=a
insert into d(id,a) select id x,a y from d union select 1,2 on duplicate key update a=y
