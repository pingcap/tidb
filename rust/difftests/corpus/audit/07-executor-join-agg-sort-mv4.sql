set @@session.tidb_mview_enable=1
create table src(id int primary key, g int, c varchar(8), i int, index ig(g,c))
create materialized view log on src (id,g,c,i)
create materialized view a1 (g,n,x) refresh fast as select g,count(*) n,max(c) xi from src where c<>'zz' or c is null group by g
create materialized view a2 (g,n) refresh fast as select g,count(*) n from src where c<>'zz' or c is null group by g
create materialized view a3 (g,n) refresh fast as select g,count(*) n from src where c<>'zz' group by g
create materialized view a4 (g,n,x) refresh fast as select g,count(*) n,max(c) from src where c<>'zz' group by g
create materialized view a5 (g,n,x) refresh fast as select g,count(*) n,max(c) from src group by g
insert into src values(1,1,'a',1),(2,null,'a',2),(3,2,null,3)
refresh materialized view a1 fast
refresh materialized view a2 fast
refresh materialized view a3 fast
refresh materialized view a4 fast
refresh materialized view a5 fast
insert into src values(4,null,'b',1),(5,1,'b',2),(6,2,'c',2)
delete from src where id in (4,5,6)
refresh materialized view a1 fast
refresh materialized view a2 fast
refresh materialized view a3 fast
refresh materialized view a4 fast
refresh materialized view a5 fast
select * from a1
select * from a2
select * from a3
select * from a4
select * from a5
insert into src values(4,null,'b',1),(5,1,'b',2),(6,2,'c',2)
refresh materialized view a1 fast
refresh materialized view a2 fast
delete from src where id in (4,5,6)
refresh materialized view a1 fast
refresh materialized view a2 fast
refresh materialized view a3 fast
refresh materialized view a4 fast
refresh materialized view a5 fast
select * from a1
select * from a2
select * from a3
select * from a4
select * from a5
insert into src values(4,1,'zz',1)
update src set c='q' where id=4
refresh materialized view a1 fast
select * from a1
update src set c='zz' where id=4
refresh materialized view a1 fast
select * from a1
update src set c='q' where id=4
update src set c='zz' where id=4
refresh materialized view a1 fast
select * from a1
