drop table if exists un1, gr1
create table un1 (id int primary key, a int, b int, unique key ua(a), unique key uab(a,b))
insert into un1 values (1,null,null),(2,null,null),(3,null,1),(4,1,1),(5,2,2),(6,null,null),(7,3,null)
analyze table un1 all columns
explain format='brief' select * from un1 where a is null
explain format='brief' select * from un1 use index(uab) where a is null and b is null
explain format='brief' select * from un1 use index(uab) where a = 3 and b is null
explain format='brief' select a from un1 use index(ua) where a is null
create table gr1 (a int, b int, c int)
insert into gr1 values (1,1,1),(1,2,3),(2,1,4)
select a,b,grouping(a),grouping(b),grouping(a,b),sum(c) from gr1 group by a,b with rollup order by 1,2,3,4
select a,grouping(c) from gr1 group by a with rollup
select a,grouping(a+1) from gr1 group by a with rollup
select a,grouping(a,c) from gr1 group by a with rollup
select grouping(a) from gr1 group by a
select a from gr1 group by a with rollup having grouping(b)=1
select a from gr1 group by a with rollup order by grouping(b)
select grouping(a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a) from gr1 group by a with rollup
select grouping() from gr1 group by a with rollup
create sequence idsq start 5 increment 3
select nextval(idsq), nextval(idsq)
alter sequence idsq restart with 50
select nextval(idsq), lastval(idsq)
alter sequence idsq increment -2 maxvalue 100 minvalue -100 restart with 7
select nextval(idsq), nextval(idsq)
set tidb_memory_debug_mode_min_heap_inuse=1, tidb_memory_debug_mode_alarm_ratio=1
explain analyze format='brief' select * from un1 order by b
set tidb_memory_debug_mode_min_heap_inuse=0, tidb_memory_debug_mode_alarm_ratio=0
