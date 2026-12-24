set @@session.tidb_mview_enable=1
create table src(id int primary key, g int, f double)
insert into src values(1,1,0.1),(2,1,0.2)
create materialized view log on src (id,g,f) purge next date_add(now(), interval 1 hour)
create materialized view m (g,s,n) refresh fast next date_add(now(), interval 1 hour) as select g,sum(f),count(*) from src group by g
select g,s,n from m
insert into src values(3,2,0.1),(4,2,0.2)
refresh materialized view m fast
select g,s,n from m
