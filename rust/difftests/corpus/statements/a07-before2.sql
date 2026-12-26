set @@session.tidb_mview_enable=1
create table a22(id int primary key,k enum('b','a'),s set('x','y'),t text,l varchar(5) charset latin1,x varbinary(5),b binary(3),asc1 varchar(5) charset ascii,g8 varchar(5) charset gbk,g1 varchar(5) charset gb18030,u varchar(5) charset utf8,v varchar(5),g int not null, index ik(k),index iss(s),index il(l),index ix(x),index ib(b),index ia(asc1),index i8(g8),index i1(g1),index iu(u),index iv(v),index ig(g))
insert into a22 values (1,'a','x','tt','l','x','b','a','g','h','u','v',1)
create materialized view log on a22 (id,k,s,t,l,x,b,asc1,g8,g1,u,v,g)
show warnings
create materialized view e1 (k,n) refresh fast as select k,count(*) from a22 group by k
create materialized view e2 (k,n) refresh fast as select l,count(*) from a22 group by l
create materialized view e3 (k,n) refresh fast as select x,count(*) from a22 group by x
create materialized view e5 (g,n,m) refresh fast as select g,count(*),max(t) from a22 group by g
create materialized view e6 (k,n) refresh fast as select s,count(*) from a22 group by s
create materialized view e7 (k,n) refresh fast as select b,count(*) from a22 group by b
create materialized view e8 (k,n) refresh fast as select asc1,count(*) from a22 group by asc1
create materialized view e9 (k,n) refresh fast as select g8,count(*) from a22 group by g8
create materialized view e10 (k,n) refresh fast as select g1,count(*) from a22 group by g1
create materialized view e11 (k,n) refresh fast as select u,count(*) from a22 group by u
show warnings
create materialized view e12 (g,n,a,b,c) refresh fast as select g,count(*),max(l),max(x),min(u) from a22 group by g
show create table e1
show create table e2
show create table e3
show create table e5
show create table e6
show create table e7
show create table e8
show create table e9
show create table e10
show create table e11
show create table e12
select column_name,column_type,character_set_name,collation_name,is_nullable from information_schema.columns where table_schema='zr' and table_name like 'e%' order by table_name,ordinal_position
create materialized view m8 (g,n,a) refresh fast as select g,count(*) n,avg(id) a from a22 group by g
create materialized view m9 (g,n,a,s) refresh fast as select g,count(*) n,avg(id) a,sum(id) from a22 group by g
create materialized view m9 (g,n,a,s) refresh fast as select g,count(*) n,std(id) a,sum(id) from a22 group by g
create materialized view log on e1 (k,n)
refresh materialized view e1 complete in place
select mview_name,refresh_method,refresh_status,refresh_failed_reason from mysql.tidb_mview_refresh_hist where mview_schema='zr' and mview_name='e1' and refresh_status='failed'
set global tidb_enable_metadata_lock=off
select @@global.tidb_enable_metadata_lock
set global tidb_enable_metadata_lock=on
compare materialized view nope as of timestamp now(6)
show warnings
