create table z1 (a int)
create table z2 (a int primary key clustered)
create table z3 (a int) shard_row_id_bits=3
create table z4 (a bigint auto_random(5,54) primary key)
create table z5 (a varchar(10) primary key clustered)
create view zv as select * from z1
create sequence zs
create temporary table zt (a int)
create global temporary table zg (a int) on commit delete rows
create table st1 (a int, unique key u(a)) engine=innodb comment='x''y' auto_increment=77 compression='zlib' row_format=dynamic stats_persistent=1
