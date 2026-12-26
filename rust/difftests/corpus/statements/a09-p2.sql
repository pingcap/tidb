create table w1 (id int, a datetime default '2020-03-27 20:20:20 123456', b timestamp default '2020-03-27 20:20:20 123456')
insert into w1 (id) values (1)
insert into w1 (id) values (1),(2)
alter table w1 add column c datetime default '2020-03-27 20:20:20 123456'
create table w2 (id int, a decimal(5,2) default '1.555', b time default '10:10:10 1')
insert into w2 (id) values (1),(2)
insert into w2 values (1, default, default)
insert into w2 set id=1, a=default(a)
update w2 set a=default
alter table w2 alter column a set default '2.777'
select default(a) from w2 limit 1
create table w3 (id int primary key, a decimal(5,2) not null default '1.555')
replace into w3 (id) values (1)
insert into w3 (id) values (1) on duplicate key update a=default
alter table w3 add column z decimal(4,1) default '1.555'
select * from w3
drop table if exists g1
create table g1 (id int primary key)
insert into g1 values (1),(2)
alter table g1 add column z decimal(4,1) default '1.555'
select * from g1
set global tidb_mview_enable=on
set tidb_mview_enable=on
create table mt (id int primary key, a int, b int)
create materialized view log on mt (a,b)
create materialized view mv1 (a, c) as select a, count(*) from mt group by a
set global tidb_enable_metadata_lock=off
select @@global.tidb_enable_metadata_lock
drop materialized view mv1
set global tidb_enable_metadata_lock=off
drop materialized view log on mt
set global tidb_enable_metadata_lock=off
select @@global.tidb_enable_metadata_lock
create materialized view log on mt (a,b)
create materialized view mv1 (a, c) as select a, count(*) from mt group by a
set global tidb_enable_metadata_lock=on
create materialized view log on mt (a,b)
create table h1 (id int, d date) partition by hash(datediff(d,'2020-01-01')) partitions 2
show create table h1
