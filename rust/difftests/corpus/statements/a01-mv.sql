set global tidb_mview_enable=on
set tidb_mview_enable=on
create table k(id int primary key, a int not null, b int not null)
create materialized view log on k(a,b)
create materialized view m1(a,s,c) as select a,sum(b),count(1) from k group by a
create table k2(id int primary key, a varchar(9) not null, b decimal(5,2) not null)
create materialized view log on k2(a,b)
create materialized view m2(a,c) as select a,count(1) from k2 group by a
