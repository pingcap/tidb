create table a(id int primary key, x int, y varchar(10))
create table b(id int primary key, x int, y varchar(10), key(x))
create table c(id int primary key, x int, y varchar(10), key(x))
insert into a values(1,1,'a'),(2,2,'b'),(3,null,null),(5,5,'e')
insert into b values(1,1,'a'),(2,3,'c'),(4,null,'d'),(6,5,'E')
insert into c values(1,1,'a'),(3,3,'c'),(5,null,'d'),(7,5,'x')
select * from a full join b on a.id=b.id order by a.id,b.id
select * from a full outer join b on a.id=b.id order by a.id,b.id
select * from a full outer join b on a.x=b.x order by a.id,b.id
select * from a full outer join b on a.x=b.x where a.id>1 order by a.id,b.id
select * from a full outer join b on a.x=b.x where b.id>1 order by a.id,b.id
select * from a full outer join b on a.x=b.x where b.id>1 and a.id>0 order by a.id,b.id
select * from a full outer join b on a.x=b.x where b.id is null order by a.id,b.id
select * from a full outer join b on a.x=b.x and a.id>1 order by a.id,b.id
select * from a full outer join b on a.x=b.x and b.id>1 and a.y<b.y order by a.id,b.id
select * from a full outer join b on a.x=b.x full outer join c on b.x=c.x order by a.id,b.id,c.id
select * from a full outer join b using(id) order by 1
select * from a full outer join b using(x) order by 1
select id from a full outer join b using(id) order by 1
select a.id,b.id from a full outer join b using(id) order by 1,2
select coalesce(a.id,b.id) k,count(*) from a full outer join b on a.id=b.id group by k order by k
select * from a natural full join b order by 1
select * from a natural full outer join b order by 1
select count(*) from a full outer join b on 1=0
select count(*) from a full outer join b on 1=1
select count(*) from a full outer join b on a.x<b.x
select * from a full outer join b on a.x=b.x order by a.id limit 2
select * from a left join (b full outer join c on b.x=c.x) on a.x=b.x order by a.id,b.id,c.id
select * from a where exists(select 1 from b full outer join c on b.x=c.x where b.x=a.x) order by 1
select * from a where a.x in (select c.x from b full outer join c on b.x=c.x) order by 1
explain format='brief' select * from a full outer join b on a.x=b.x where a.id>1
explain format='brief' select * from a full outer join b on a.x=b.x
select /*+ merge_join(a,b) */ * from a full outer join b on a.x=b.x order by a.id,b.id
select /*+ inl_join(b) */ * from a full outer join b on a.x=b.x order by a.id,b.id
-- expect-diff: open audit finding
show warnings
create view v as select a.id i,b.id j from a full outer join b on a.id=b.id
show create view v
select * from v order by i,j
delete a from a full outer join b on a.id=b.id where b.id is null
select * from a order by id
update a full outer join b on a.id=b.id set a.x=9,b.x=9
select * from a order by id
select * from b order by id
