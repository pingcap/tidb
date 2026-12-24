create table w(id int primary key, b int, c int, d int, e bigint as (c+1) virtual, key(c), key(d))
insert into w(id,b,c,d) values(1,1,1,1),(2,2,2,2),(3,3,3,3),(4,null,null,4)
create table v(id int primary key, x int, y int, c int, d int, e bigint as (c+100) virtual, key(c), key(d))
insert into v(id,x,y,c,d) values(1,11,21,31,41),(2,12,22,32,42),(3,13,23,33,43)
select /*+ use_index_merge(w) */ e+0 from w where c=1 or d=2
select /*+ use_index_merge(w) */ max(e) from w where c=1 or d=2
select /*+ use_index_merge(w) */ sum(b) from w where c=1 or d=2 or (e=2 and c=1)
select /*+ use_index_merge(w) */ id from w where (c=1 or d=2) and e=2
select /*+ use_index_merge(w) */ id from w where (c=1 or d=2) order by e desc limit 1
select /*+ use_index(w,c) */ max(e) from w where c<3
select /*+ use_index(w,c) */ e,count(*) from w where c<3 group by e
select /*+ ignore_index(w,c,d) */ max(e) from w where c<3
select /*+ use_index_merge(v) */ y,e from v where c=31 or d=42
select /*+ use_index_merge(v) */ e,id from v where c=31 or d=42
begin
insert into v(id,x,y,c,d) values(9,19,29,31,42)
insert into w(id,b,c,d) values(9,1,1,9)
select /*+ use_index_merge(v) */ y,e from v where c=31 or d=42
select /*+ use_index_merge(v) */ e,id from v where c=31 or d=42
select /*+ use_index_merge(v) */ * from v where c=31 or d=42
select /*+ use_index(v,c) */ y,e from v where c=31
select /*+ use_index(v,c) */ e,id from v where c=31
select /*+ use_index() */ y,e from v where c=31
select /*+ use_index() */ e,x from v where c=31
select /*+ use_index_merge(w) */ max(e) from w where c=1 or d=2
select /*+ use_index_merge(w) */ id from w where (c=1 or d=2) and e=2
update w set b=e where c=1 or d=2
select * from w
rollback
delete /*+ use_index_merge(w) */ from w where (c=1 or d=2) and e=2
select * from w
