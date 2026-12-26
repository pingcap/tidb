create database a9
use a9
create table u0(id int primary key, c datetime)
create table u1(id int primary key, c datetime) ttl = c + interval 'abc' day
create table u2(id int primary key, c datetime) ttl = c + interval '1x' day
create table u3(id int primary key, c datetime) ttl = c + interval '' day
create table u4(id int primary key, c datetime) ttl = c + interval '1.5' day
create table u4b(id int primary key, c datetime) ttl = c + interval 1.5 day
create table u5(id int primary key, c datetime) ttl = c + interval 99999 year
create table u6(id int primary key, c datetime) ttl = c + interval null day
create table u7(id int primary key, c datetime) ttl = c + interval 99999999999999999999 hour
create table u8(id int primary key, c datetime) ttl = c + interval '1:3' hour_minute
create table u9(id int primary key, c datetime) ttl = c + interval 'x:3' hour_minute
create table u10(id int primary key, c datetime) ttl = c + interval '1' day
alter table u0 ttl = c + interval 'abc' hour
alter table u0 ttl = c + interval 99999 year
show create table u0
create table w (a int)
insert into w values (1)
alter table w add column c1 varchar(30) default 'CURRENT_TIMESTAMP'
alter table w add column c2 varchar(30) default 'current_timestamp'
alter table w add column c3 enum('CURRENT_TIMESTAMP','x') default 'CURRENT_TIMESTAMP'
alter table w add column c4 set('CURRENT_TIMESTAMP','x') default 'CURRENT_TIMESTAMP'
alter table w add column c5 varbinary(30) default 'CURRENT_TIMESTAMP'
alter table w add column c6 int default 'CURRENT_TIMESTAMP'
alter table w add column c7 text default ('CURRENT_TIMESTAMP')
alter table w add column c8 date default 'CURRENT_TIMESTAMP'
alter table w add column c9 time default 'CURRENT_TIMESTAMP'
alter table w add column c10 timestamp default 'current_timestamp'
select * from w
create table s1 (a int) shard_row_id_bits=4 pre_split_regions=2 partition by range(a) (partition p0 values less than (10), partition p1 values less than (20))
create table g1 (a int not null, b int as (a+1) not null, c int)
alter table g1 add primary key (b)
alter table g1 add primary key (a, b)
alter table g1 add column d int, add primary key (b)
create table g2 (a int not null, b int as (a+1) stored not null, c int)
alter table g2 add primary key (b)
show create table g1
show create table g2
create sequence sq1
alter sequence sq1 restart restart with 50
select nextval(sq1)
alter sequence sq1 restart with 5 restart with 9
select nextval(sq1)
alter sequence sq1 restart with 70 restart
select nextval(sq1)
alter sequence sq1 restart
select nextval(sq1)
create table ts1 (a timestamp default curdate())
create table ts2 (a timestamp default current_date())
create table ts3 (a timestamp default (current_date))
create table ts4 (a timestamp default (curdate()))
create table ts5 (a timestamp(3) default (curdate()))
create table ts6 (a datetime default (curdate()), b date default (current_date))
alter table ts6 add column c timestamp default (curdate())
alter table ts6 add column c timestamp default (curdate()) , add column d int
alter table ts6 modify column a timestamp default (curdate())
alter table ts6 alter column a set default (current_date)
create table ts7 (a timestamp)
alter table ts7 alter column a set default (current_date)
show create table ts6
show create table ts7
create sequence s6
select nextval(s6)
rename table s6 to s66
show create sequence s66
select sequence_name from information_schema.sequences where sequence_schema='a9' order by 1
create table t33 (a int) partition by key() partitions 3
create table t34 (a int primary key) partition by key() partitions 3
create table t35 (a int not null, unique key(a)) partition by key() partitions 3
create table t36 (a int, unique key(a)) partition by key() partitions 3
create table t37 (a int) partition by linear key() partitions 3
create table t38 (a int)
alter table t38 partition by key() partitions 3
create table r1 (a datetime(3))
insert into r1 values ('2020-01-01 10:11:12.567')
alter table r1 modify column a int unsigned
alter table r1 modify column a int
alter table r1 modify column a smallint
create table r2 (a time(3))
insert into r2 values ('800:11:12.567')
alter table r2 modify column a smallint
create table ps (t text)
create table c30 (s text, foreign key(s) references ps(t))
create table c31 (s text, key(s(5)), foreign key(s) references ps(t))
create view v1 as select 1 as a
create table c32 (a int, foreign key(a) references v1(a))
alter table u0 add foreign key (id) references v1(a)
create table ar (a bigint primary key auto_random)
create table ar3 (a bigint primary key auto_random(3))
create table ar4 (a bigint primary key auto_random(3,40))
create table ar5 (a bigint unsigned primary key auto_random(3,40))
create table if not exists ar (a bigint primary key auto_random)
create table ar6 (a int, primary key(a)) 
create table t3 (a datetime) partition by range columns (a) interval (1 month) first partition less than ('2020-01-01') last partition less than ('2020-08-01')
alter table t3 last partition less than ('2020-08-15')
alter table t3 first partition less than ('2020-01-15')
create table d1 (a decimal(5,2) default '1.555')
insert into d1 values ()
select * from d1
create table d2 (b int)
alter table d2 add column a decimal(5,2) default '1.555'
alter table d2 modify column a decimal(5,1) default '1.555'
alter table d2 alter column a set default '1.777'
create table d3 (a decimal(5,2) default 1.555, b int default '1.6', c float default '1.55555555555', d varchar(3) default 'abcd')
create table d4 (a decimal(5,2) default 1.555, b double(5,2) default '1.555', c float(5,2) default '1.555')
insert into d4 (a) values (default)
show create table d4
create sequence s8 increment -9223372036854775808
create sequence s9
alter sequence s9 increment -9223372036854775808
create table mt (a int, b int)
create materialized view log on mt (a,b)
set global tidb_enable_metadata_lock=off
select @@global.tidb_enable_metadata_lock
create table mt2 (a int, b int)
create materialized view log on mt2 (a,b)
drop materialized view log on mt
set global tidb_enable_metadata_lock=off
select @@global.tidb_enable_metadata_lock
create materialized view log on mt2 (a,b)
set global tidb_enable_metadata_lock=on
