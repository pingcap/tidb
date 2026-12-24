set @@session.tidb_mview_enable=1
create table src (g int not null, d decimal(65,30) not null, f double(8,2) not null, v varchar(8) not null, i int not null)
create materialized view log on src (g,d,f,v,i)
insert into src values (1,60000000000000000000000000000000000,0.1,'1',1)
create materialized view mf (g,sd,sf,n) refresh fast as select g,sum(d),sum(f),count(*) from src group by g
create materialized view mc (g,sd,sf,n) refresh fast as select g,sum(d),sum(f),count(*) from src group by g
create materialized view sm (g,n) refresh fast as select g,count(*) from src where cast(v as signed)>0 group by g
show create materialized view mf
select * from mf
insert into src values (1,1,0.2,'2',2),(2,2,0.1,'2x',2),(2,3,0.2,'3',3)
refresh materialized view mf fast
select g,sd,sf+0e0,n from mf
refresh materialized view mc complete delta apply
select g,sd,sf+0e0,n from mc
refresh materialized view mc complete delta apply
refresh materialized view sm fast
show warnings
select * from sm
delete from src where i=2
update src set f=1.17 where i=3
refresh materialized view mf fast
select g,sd,sf+0e0,n from mf
refresh materialized view mc complete
select g,sd,sf+0e0,n from mc
insert into src values (1,60000000000000000000000000000000000,0.1,'1',1)
refresh materialized view mf fast
refresh materialized view mc complete delta apply
select g,sd,sf+0e0,n from mf
set sql_mode=''
refresh materialized view mf fast
refresh materialized view mc complete delta apply
refresh materialized view mc complete
select g,sd,sf+0e0,n from mf
create materialized view mv_no_sum (g,n) refresh fast as select g,count(*) from src group by g
show warnings
create materialized view mv_sum (g,sf,n) refresh fast as select g,sum(f),count(*) from src group by g
show warnings
