create table z(id bigint primary key, bt bit(8), da date, dt datetime, tm time, y year, e enum('a','b','c'), st set('x','y'), f double, d decimal(10,2), v varchar(20), u bigint unsigned, j json, g int as (id+1) virtual, fl float, bl blob)
insert into z(id,bt,da,dt,tm,y,e,st,f,d,v,u,j,fl,bl) values (1,5,'2024-01-01','2024-01-01','01:00:00',2001,1,1,1.5,1.25,'abc',5,'[1,2]',1.5,'xyz'),(2,6,'2024-01-02','2024-01-02','02:00:00',2002,2,2,2.5,2.25,null,5,'[1,2]',2.5,'xyzz'),(3,null,null,null,null,null,null,null,null,null,'abcd',5,null,null,null)
analyze table z all columns
set @@tidb_stats_load_sync_wait=60000
explain format='verbose' select id from z
explain format='verbose' select id from z order by v
explain format='verbose' select bt from z
explain format='verbose' select bt from z order by v
explain format='verbose' select da from z
explain format='verbose' select da from z order by v
explain format='verbose' select dt from z
explain format='verbose' select dt from z order by v
explain format='verbose' select tm from z
explain format='verbose' select tm from z order by v
explain format='verbose' select y from z
explain format='verbose' select y from z order by v
explain format='verbose' select e from z
explain format='verbose' select e from z order by v
explain format='verbose' select st from z
explain format='verbose' select st from z order by v
explain format='verbose' select f from z
explain format='verbose' select f from z order by v
explain format='verbose' select d from z
explain format='verbose' select d from z order by v
explain format='verbose' select v from z
explain format='verbose' select v from z order by v
explain format='verbose' select u from z
explain format='verbose' select u from z order by v
explain format='verbose' select j from z
explain format='verbose' select j from z order by v
explain format='verbose' select g from z
explain format='verbose' select g from z order by v
explain format='verbose' select fl from z
explain format='verbose' select fl from z order by v
explain format='verbose' select bl from z
explain format='verbose' select bl from z order by v
explain format='verbose' select bt,da from z
explain format='verbose' select bt,da from z order by v
explain format='verbose' select e,st from z
explain format='verbose' select e,st from z order by v
explain format='verbose' select id,g from z
explain format='verbose' select id,g from z order by v
explain format='verbose' select u,v from z
explain format='verbose' select u,v from z order by v
explain format='verbose' select d,j from z
explain format='verbose' select d,j from z order by v
alter table z drop column bt
explain format='verbose' select id from z
alter table z drop column da
explain format='verbose' select id from z
alter table z drop column tm
explain format='verbose' select id from z
alter table z drop column y
explain format='verbose' select id from z
alter table z drop column e
explain format='verbose' select id from z
alter table z drop column st
explain format='verbose' select id from z
alter table z drop column f
explain format='verbose' select id from z
alter table z drop column d
explain format='verbose' select id from z
alter table z drop column j
explain format='verbose' select id from z
alter table z drop column fl
explain format='verbose' select id from z
alter table z drop column bl
explain format='verbose' select id from z
alter table z drop column g
explain format='verbose' select id from z
