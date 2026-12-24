create table w(id int primary key, b int, c int, d int, e bigint as (c+1) virtual, key(e), key(c), key(d))
insert into w(id,b,c,d) values(1,1,1,1),(2,2,2,2),(3,3,3,3),(4,null,null,4)
select id,e from w where c=1 or d=2
select /*+ use_index_merge(w) */ id,e from w where c=1 or d=2
select /*+ use_index_merge(w) */ id,e from w where c in (1,1) or e>=0
select /*+ use_index_merge(w) */ sum(b) from w where c in (1,1) or e>=0
select /*+ use_index_merge(w) */ count(*) from w where (c in (1,1) or e>=0) and b>0
select /*+ use_index_merge(w) */ id,e from w where c=1 or d=2 order by id limit 2
select /*+ use_index_merge(w) */ id,b from w where (c=1 or d=2) and e > 1
select /*+ use_index_merge(w) */ e,count(*) from w where c=1 or d=2 group by e
select /*+ use_index_merge(w) */ max(e) from w where c=1 or d=2
select /*+ use_index_merge(w) */ * from w where c=1 or d=2
select /*+ use_index_merge(w) */ x.id, y.e from w x join w y on x.id=y.id where y.c=1 or y.d=2
select /*+ use_index_merge(w) */ id,e from w where c=1 and d=1
update w set b=e where c=1 or d=2
select * from w
delete from w where (c=1 or d=2) and e=2
select * from w
begin
insert into w(id,b,c,d) values(9,1,1,9)
select /*+ use_index_merge(w) */ id,e from w where c=1 or d=2
rollback
explain format='brief' select /*+ use_index_merge(w) */ id,e from w where c=1 or d=2
create table m(id int primary key, c int, d int, e bigint as (c+1) virtual, key(c), key(d))
insert into m(id,c,d) values(1,1,1),(2,2,2),(3,3,3)
select /*+ use_index_merge(m) */ id,e from m where c=1 or d=2
select /*+ use_index_merge(m) */ id,e from m where (c=1 or d=2) and e=2
select /*+ use_index(m,c) */ id,e from m where c<3
create table s(id int primary key, c int, d int, e bigint as (c+1) stored, key(c), key(d))
insert into s(id,c,d) values(1,1,1),(2,2,2),(3,3,3)
select /*+ use_index_merge(s) */ id,e from s where c=1 or d=2
