create table p(a int, b int)
insert into p values(1,1),(2,2),(3,null),(4,4),(5,null)
alter table p add unique index ui(b)
alter table p add index ii(a),add index jj(a,b)
alter table p add index m1(b)
alter table p modify column b varchar(20)
alter table p modify column a bigint
alter table p modify column b int
alter table p drop index m1
alter table p add primary key(a) nonclustered
alter table p drop primary key
alter table p add column z int default 5, drop column b
select job_type,schema_state,row_count,state from information_schema.ddl_jobs where table_name='p' and db_name=database()
create table pp(a int, b int) partition by hash(a) partitions 3
insert into pp values(1,1),(2,2),(3,3),(4,4),(5,5),(6,6)
alter table pp add index i1(b)
alter table pp add unique index g1(b) global
alter table pp add unique index g2(b,a)
alter table pp drop index g1
admin check table pp
select job_type,schema_state,row_count,state from information_schema.ddl_jobs where table_name='pp' and db_name=database()
