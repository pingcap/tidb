create table u (id int primary key, c0 int, c1 varchar(20), c2 varchar(20), unique key uk(c0))
insert into u values (1, 1, null, 'green')
begin optimistic
insert into u values (2, 1, 'red', 'white')
delete from u where c1 is null
update u set c2 = 'green' where c2 between 'purple' and 'white'
commit
select * from u
begin optimistic
insert into u values (2, 1, 'red', 'white')
update u set c2 = 'green' where c2 between 'purple' and 'white'
commit
begin optimistic
insert into u values (2, 1, 'red', 'white')
delete from u where id=2
insert into u values (3, 1, 'red', 'white')
update u set c2='x' where id=3
commit
select * from u
create table um (id int primary key, j json, c int, unique key uk((cast(j as signed array))))
insert into um values (1, '[1,2]', 1)
begin optimistic
insert into um values (2, '[2,3]', 1)
delete from um where id=1
update um set c=5 where id=2
commit
select * from um
create table s (a int) shard_row_id_bits=4
insert into s values (1),(2)
alter table s auto_increment=576460752303423487
insert into s values (4)
insert into s values (5),(6)
select a from s order by a
create table s2 (a int) shard_row_id_bits=4
alter table s2 shard_row_id_bits=2
alter table s2 auto_increment=576460752303423487
insert into s2 values (4)
select a from s2 order by a
create table s3 (a int) shard_row_id_bits=2
alter table s3 auto_increment=2305843009213693950
insert into s3 values (4)
insert into s3 values (5)
select a from s3 order by a
create table v1 (id int, v vector(2) not null, w int not null)
insert into v1 values (1,'[1,2]',1),(2,'[3,4]',1)
insert into v1 values (3,null,1)
insert into v1 values (3,null,1),(4,null,1)
insert ignore into v1 values (3,null,1)
insert ignore into v1 values (3,null,null),(4,null,null)
insert into v1 select 3,null,1
update v1 set v=null
update ignore v1 set v=null
insert into v1 (id,w) values (3,1)
insert ignore into v1 (id,w) values (3,1)
insert into v1 values (1,'[1,2]',1) on duplicate key update v=null
replace into v1 values (3,null,1)
select * from v1 order by id,w
set sql_mode=''
insert into v1 values (3,null,1)
insert into v1 values (3,null,1),(4,null,1)
insert ignore into v1 values (3,null,1)
insert into v1 select 3,null,1
update v1 set v=null
update v1 set v=null where id=1
update ignore v1 set v=null
insert into v1 (id,w) values (3,1)
insert ignore into v1 (id,w) values (3,1)
replace into v1 values (3,null,1),(4,null,2)
select * from v1 order by id,w
create table v2 (id int primary key, v vector(2) not null)
insert into v2 values (1,'[1,2]')
insert into v2 values (1,'[1,2]') on duplicate key update v=null
update v2 set v=null where id=1
select * from v2
set sql_mode=default
create table n1 (a bigint unsigned auto_increment primary key, b int)
insert into n1(b) values (1)
show table n1 next_row_id
create table n2 (a bigint unsigned auto_random primary key, b int)
insert into n2(b) values (1)
show table n2 next_row_id
create table n3 (a bigint auto_increment primary key, b int)
insert into n3(b) values (1)
show table n3 next_row_id
create table n4 (a bigint unsigned auto_increment primary key, b int) auto_id_cache 100
insert into n4(b) values (1)
show table n4 next_row_id
create table n5 (a bigint auto_increment primary key, b int)
insert into n5 values (50000,1)
insert into n5(b) values (1)
show table n5 next_row_id
create table n6 (a bigint unsigned auto_increment primary key, b int)
insert into n6 values (50000,1)
insert into n6(b) values (1)
show table n6 next_row_id
create table m1 (a bigint auto_increment primary key, b int)
alter table m1 auto_increment=9223372036854775807
insert into m1(b) values (1)
insert into m1(b) values (1)
select * from m1
create table m2 (a bigint unsigned auto_increment primary key, b int)
alter table m2 auto_increment=18446744073709551615
insert into m2(b) values (1)
insert into m2(b) values (1)
select * from m2
create table m3 (a bigint auto_increment primary key, b int)
alter table m3 auto_increment=9223372036854775805
insert into m3(b) values (1),(2),(3),(4)
insert into m3(b) values (1),(2)
insert into m3(b) values (1)
insert into m3(b) values (1)
select * from m3
select column_name, ordinal_position from information_schema.columns where table_name='statements_summary' and table_schema='information_schema' and ordinal_position between 44 and 49
select table_name, count(*) from information_schema.columns where table_name like '%statements_summary%' group by table_name order by table_name
select ia_exec_count from information_schema.statements_summary limit 0
create table pk1 (id int primary key)
create table fk2 (x int, y int, foreign key (y) references pk1(id))
show columns from fk2
select column_name,column_key from information_schema.columns where table_name='fk2' and table_schema='zr'
desc fk2
create table fk3 (x int, y int)
alter table fk3 add foreign key (y) references pk1(id)
show columns from fk3
create table k1 (a int, b int, c int, d int, e int, f int, unique(a), unique(b,c), key(d), key(e,f), unique(c), key(c,d))
show columns from k1
alter table k1 drop index a
show columns from k1
alter table k1 drop index c
show columns from k1
create table k2 (a int not null, b int, primary key(a) nonclustered, key(a), unique(b), key(b))
show columns from k2
alter table k2 drop index b
show columns from k2
alter table k2 drop index b_2
show columns from k2
create table k3 like fk2
show columns from k3
select tidb_row_id_sharding_info from information_schema.tables where table_schema='mysql' and table_name='user'
select table_name, tidb_row_id_sharding_info from information_schema.tables where table_schema in ('zr','information_schema','sys','performance_schema','metrics_schema') and (table_name like 's%' or table_schema='sys') order by table_name limit 30
select count(*)>10 from performance_schema.tidb_profile_goroutines
select count(*)>1 from performance_schema.tidb_profile_memory
select count(*)>1 from performance_schema.tidb_profile_allocs
update performance_schema.setup_actors set host='x'
update information_schema.tables set table_name='x'
update information_schema.tables t set t.table_name='x' where 1=0
update information_schema.tables t, zr.n1 set zr.n1.b=1
update zr.n1, information_schema.tables t set t.table_name='x'
delete from information_schema.tables
insert into information_schema.tables(table_name) values ('x')
update (select 1 a) t set a=1
update mysql.user u, information_schema.tables t set u.host='q' where 1=0
