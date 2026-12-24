set @@session.tidb_mview_enable=1
create table src(id int primary key, g int, a int, b int, c varchar(5), index ig(g))
create materialized view log on src (id,g,a,b,c)
create materialized view b1 (g,n,s,x) refresh fast as select g,count(*) n,sum(a or b),count(a or b) from src group by g
create materialized view b2 (g,n,s,x) refresh fast as select g,count(*) n,sum(not a),count(not a) from src group by g
create materialized view b3 (g,n,s,x) refresh fast as select g,count(*) n,sum(a and b),count(a and b) from src group by g
create materialized view b4 (g,n,s,x) refresh fast as select g,count(*) n,sum(a=b),count(a=b) from src group by g
create materialized view b5 (g,n,s,x) refresh fast as select g,count(*) n,sum(a between b and 3),count(a between b and 3) from src group by g
create materialized view b6 (g,n,s,x) refresh fast as select g,count(*) n,sum(a in (1,null)),count(a in (1,null)) from src group by g
create materialized view b7 (g,n,s,x) refresh fast as select g,count(*) n,sum(c like 'a%'),count(c like 'a%') from src group by g
create materialized view b8 (g,n,s,x) refresh fast as select g,count(*) n,sum(a xor b),count(a xor b) from src group by g
create materialized view b9 (g,n,s,x) refresh fast as select g,count(*) n,sum(-a),count(-a) from src group by g
create materialized view b10 (g,n,s,x) refresh fast as select g,count(*) n,sum(a|b),count(a|b) from src group by g
create materialized view b11 (g,n,x) refresh fast as select g,count(*) n,max(a) from src where b or c is null group by g
create materialized view b12 (g,n,x) refresh fast as select g,count(*) n,max(a) from src where b xor a group by g
create materialized view b13 (g,n,s,x) refresh fast as select g,count(*) n,sum(a is null),count(a is null) from src group by g
create materialized view b14 (g,n,s,x) refresh fast as select g,count(*) n,sum(a-b),count(a-b) from src where not a or b group by g
insert into src values(1,1,1,null,'a'),(2,1,null,1,'b'),(3,1,0,null,null),(4,1,null,0,'ab'),(5,1,null,null,''),(6,2,0,0,'x'),(7,2,2,1,null)
refresh materialized view b1 fast
refresh materialized view b2 fast
refresh materialized view b3 fast
refresh materialized view b4 fast
refresh materialized view b5 fast
refresh materialized view b6 fast
refresh materialized view b7 fast
refresh materialized view b8 fast
refresh materialized view b9 fast
refresh materialized view b10 fast
refresh materialized view b11 fast
refresh materialized view b12 fast
refresh materialized view b13 fast
refresh materialized view b14 fast
select * from b1
select * from b2
select * from b3
select * from b4
select * from b5
select * from b6
select * from b7
select * from b8
select * from b9
select * from b10
select * from b11
select * from b12
select * from b13
select * from b14
insert into src values (8,1,null,null,'q'),(9,2,1,0,null)
update src set a=null where id in (1,6)
delete from src where id in (4,7)
refresh materialized view b1 fast
refresh materialized view b2 fast
refresh materialized view b3 fast
refresh materialized view b4 fast
refresh materialized view b5 fast
refresh materialized view b6 fast
refresh materialized view b7 fast
refresh materialized view b8 fast
refresh materialized view b9 fast
refresh materialized view b10 fast
refresh materialized view b11 fast
refresh materialized view b12 fast
refresh materialized view b13 fast
refresh materialized view b14 fast
select * from b1
select * from b2
select * from b3
select * from b4
select * from b5
select * from b6
select * from b7
select * from b8
select * from b9
select * from b10
select * from b11
select * from b12
select * from b13
select * from b14
update src set a=b,b=a where id<9
refresh materialized view b1 complete delta apply
refresh materialized view b2 complete delta apply
refresh materialized view b3 complete delta apply
refresh materialized view b4 complete delta apply
refresh materialized view b5 complete delta apply
refresh materialized view b6 complete delta apply
refresh materialized view b7 complete delta apply
refresh materialized view b8 complete delta apply
refresh materialized view b9 complete delta apply
refresh materialized view b10 complete delta apply
refresh materialized view b11 complete delta apply
refresh materialized view b12 complete delta apply
refresh materialized view b13 complete delta apply
refresh materialized view b14 complete delta apply
select * from b1
select * from b2
select * from b3
select * from b4
select * from b5
select * from b6
select * from b7
select * from b8
select * from b9
select * from b10
select * from b11
select * from b12
select * from b13
select * from b14
update src set a=b,b=a where id<9
refresh materialized view b1 fast
refresh materialized view b2 fast
refresh materialized view b3 fast
refresh materialized view b4 fast
refresh materialized view b5 fast
refresh materialized view b6 fast
refresh materialized view b7 fast
refresh materialized view b8 fast
refresh materialized view b9 fast
refresh materialized view b10 fast
refresh materialized view b11 fast
refresh materialized view b12 fast
refresh materialized view b13 fast
refresh materialized view b14 fast
select * from b1
select * from b2
select * from b3
select * from b4
select * from b5
select * from b6
select * from b7
select * from b8
select * from b9
select * from b10
select * from b11
select * from b12
select * from b13
select * from b14
