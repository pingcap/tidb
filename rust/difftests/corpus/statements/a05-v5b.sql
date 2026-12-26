drop database if exists a05v;
create database a05v;
use a05v;create table a(id int primary key, i int, v vector(2))
create table b(id int primary key, v vector(2));
insert into a values(1,1,'[1,2]'),(2,2,null),(3,3,'[5,6]');
insert into b values(1,'[1,2]'),(2,null),(4,'[7,8]');
select /*+ hash_join(a,b) */ a.id,vec_as_text(a.v),vec_as_text(b.v) from a join b on a.id=b.id order by a.id;
select /*+ hash_join(a,b) */ a.id,vec_as_text(a.v),vec_as_text(b.v) from a left join b on a.id=b.id order by a.id;
select /*+ hash_join(a,b) */ a.id,b.id,a.v,b.v from b right join a on a.id=b.id and a.v=b.v order by a.id;
select /*+ hash_join(a,b) */ a.id from a join b on a.id=b.id and vec_l2_distance(a.v,b.v)<1;
with c as (select id,v from a) select x.id,vec_as_text(x.v),vec_as_text(y.v) from c x join c y on x.id=y.id order by x.id;
select /*+ hash_join(a,b) */ a.id from a join b on a.v=b.v;
select a.id from a where v in (select v from b);
select /*+ hash_join(a,b) */ a.id from a join b on a.i=b.v;
select hex(v) from a;
select unix_timestamp(v) from a order by id;
