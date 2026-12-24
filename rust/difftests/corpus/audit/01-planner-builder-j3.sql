set tidb_enable_full_outer_join=on
create table a(id int primary key, x int, y varchar(10))
create table b(id int primary key, x int, y varchar(10), key(x))
insert into a values(1,1,'a'),(2,2,'b'),(3,null,null),(5,5,'e')
insert into b values(1,1,'a'),(2,3,'c'),(4,null,'d'),(6,5,'E')
-- expect-diff: open audit finding
update a full outer join b on a.id=b.id set a.x=9 where b.id=1
-- expect-diff: open audit finding
update a full outer join b on a.id=b.id set b.x=9 where a.id is null
-- expect-diff: open audit finding
update (select a.id i from a full outer join b on a.id=b.id) q join a on a.id=q.i set a.x=7
update a set x=(select count(*) from (select a.id from a a full outer join b on a.id=b.id) z)
-- expect-diff: open audit finding
update a, (select b.id i from a full outer join b on a.id=b.id) q set a.x=3 where a.id=q.i
delete a,b from a full outer join b on a.id=b.id where a.id>4
delete from a where id in (select b.id from b full outer join a on a.id=b.id)
select * from a order by id
-- expect-diff: open audit finding
select * from b order by id
insert into a select 10+b.id,a.x,a.y from a full outer join b on a.id=b.id
select * from a order by id
