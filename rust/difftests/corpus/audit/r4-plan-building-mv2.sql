set @@session.tidb_mview_enable=1
create table src(id int primary key, g int not null, a int, b int, index ig(g))
create materialized view log on src (id,g,a,b)
create materialized view v5 (g,n) refresh fast as select g,count(*) n from src where (a=1 or b=1) and (a=0 or b=0) group by g
create materialized view v6 (g,n) refresh fast as select g,count(*) n from src where (a+1)*2=4 group by g
create materialized view v7 (g,n) refresh fast as select g,count(*) n from src where a is not null and (b=1 or b=2) group by g
create materialized view v8 (g,n) refresh fast as select g,count(*) n from src where a=1 and not (b=1 or a=1) group by g
insert into src values(1,1,1,null),(2,1,null,0),(3,1,null,null),(4,1,0,null),(5,2,1,0),(6,2,0,1),(7,2,1,1),(8,3,1,2),(9,3,2,null)
refresh materialized view v5 fast
refresh materialized view v6 fast
refresh materialized view v7 fast
refresh materialized view v8 fast
select * from v5
select * from v6
select * from v7
select * from v8
refresh materialized view v5 fast
refresh materialized view v6 fast
refresh materialized view v7 fast
select * from v5
select * from v6
select * from v7
