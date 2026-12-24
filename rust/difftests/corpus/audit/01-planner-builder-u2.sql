create table a(id int primary key, x int, y varchar(10))
create table b(id int primary key, x int, y varchar(10), key(x))
insert into a values(1,1,'a'),(2,2,'b'),(3,null,null),(5,5,'e')
insert into b values(1,1,'a'),(2,3,'c'),(4,null,'d'),(6,5,'E')
set sql_mode=''
delete a from a join (select id,x,y from b group by x) q on a.id=q.id where a.id=2
delete a from a,(select id,x,y from b group by x) q where a.id=q.id and a.id=1
select * from a order by id
update a set x=(select y from b group by x limit 1) where id=3
update a set x=(select id from b group by x limit 1) where x>1
-- expect-diff: open audit finding
with c as (select id,x from b group by x) update a join c on 1=1 set a.x=c.id where a.id=3
with c as (select id,x from b group by x) update a set x=(select max(id) from c) where a.id=3
create view v as select id,x from b group by x
-- expect-diff: open audit finding
update a join v on 1 set a.x=v.id where a.id=3
update a,b set a.x=(select id from b group by x limit 1) where a.id=b.id
-- expect-diff: open audit finding
update a join b on a.id in (select id from b group by x) set a.x=1
insert into a select id+100,x,y from b group by x
replace into a select id+200,x,y from b group by x
create table e as select id,x,y from b group by x
insert into a values((select id+300 from b group by x limit 1),1,1)
insert into a select id+100,x,y from b group by x on duplicate key update x=a.x+1
-- expect-diff: open audit finding
select x,count(*) from a group by x order by x
set sql_mode=default
set tidb_isolation_read_engines='tiflash'
select * from a
-- expect-diff: open audit finding
delete from a
-- expect-diff: open audit finding
update a set x=1
-- expect-diff: open audit finding
insert into a select * from b
-- expect-diff: open audit finding
delete a from a join b on a.id=b.id
set sql_mode=''
select * from a
delete from a
update a set x=1
insert into a select * from b
