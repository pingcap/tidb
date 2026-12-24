set tidb_opt_fix_control='44262:ON,44389:"ON" , 1:2'
select @@tidb_opt_fix_control
set tidb_opt_fix_control='44262:ON,44262:OFF'
show warnings
set tidb_opt_fix_control='44262'
set tidb_opt_fix_control='a:1'
set tidb_opt_fix_control='-1:1'
set tidb_opt_fix_control='99999999999999999999:1'
set tidb_opt_fix_control='1:"abc'
set tidb_opt_fix_control='1:"abc"xx,2:3'
set tidb_opt_fix_control=''
set tidb_opt_fix_control='1:,2:'
set tidb_opt_fix_control=',1:2'
set tidb_opt_fix_control='1:2,,3:4'
select /*+ set_var(tidb_opt_fix_control='44262') */ 1
-- expect-diff: open audit finding
show warnings
create table d(a int primary key, b int, c int as (b+1), h int, unique key((b+2)))
insert into d(a,b,h) values (1,1,1)
insert into d(a,b) values (1,2) on duplicate key update c=5
insert into d(a,b) values (1,2) on duplicate key update c=default
insert into d(a,b) values (1,2) on duplicate key update c=default(c)
insert into d(a,b) values (1,2) on duplicate key update c=default(b)
insert into d(a,b) values (1,2) on duplicate key update zz=1
insert into d(a,b) values (1,2) on duplicate key update d.a=default
insert into d(a,b) values (1,2) on duplicate key update b=default
select * from d
insert into d(a,b) values (1,2) on duplicate key update b=(select 1 union all select 2)
insert into d(a,b) values (7,7) on duplicate key update b=(select 1 union all select 2)
select * from d
-- expect-diff: open audit finding
insert into d(a,b) values (1,2) on duplicate key update _v$_expression_index_0=3
insert into d(a,b) values (1,3) on duplicate key update b=values(b)+1, h=b*10
insert into d(a,b) select 1,9 on duplicate key update b=values(b)+1, h=b*10
select * from d
create table e1(a int primary key, b int)
create table e2(a int primary key, b int)
insert into e1 values (1,1),(2,2),(3,3)
insert into e2 values (1,1),(2,2),(4,4)
delete x from e1 x join e2 y on x.a=y.a where x.a=1
delete x, y from e1 x left join e2 y on x.a=y.a where x.a>=2
select * from e1
select * from e2
insert into e1 values (1,1),(2,2),(3,3)
delete e1 from e1, e1 as z where e1.a=z.a+1
select * from e1
delete z from e1 join e1 as z on e1.a=z.a
select * from e1
