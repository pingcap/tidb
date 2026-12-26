create table z(a int, b int, key(a))
create table pk(id bigint primary key, uk bigint unsigned, unique key(uk))
insert into z values(1,2)
select `values`(a) from z
insert into z values(1,2) on duplicate key update b=`values`(a)
select values(a) from z
select 1 member of ((1,2))
select (1,2) member of ('[1]')
select (1,2) member of ((1,2))
select 1 member of ('[1,2]')
create table x1(a int auto_increment key, b int auto_increment key)
create table x2(a int key, b int key)
create table x3(a int auto_increment, b int auto_increment)
create table x4(a int auto_increment key, b int key)
create table x5(a int auto_increment, b int key, c int key)
create table x6(a int auto_increment key, b int, primary key(b))
create table x7(a int auto_increment, primary key(a), primary key(a))
explain format='brief' select id from pk where id <> 9223372036854775807
explain format='brief' select id from pk where id <> -9223372036854775808
explain format='brief' select * from pk where uk <> 0
explain format='brief' select a from z where a<>9223372036854775807
explain format='brief' select /*+ inl_join(z) */ * from pk join z on pk.id=z.a
explain format='brief' select /*+ use_index(z,a) */ a from z where a is not null
explain format='brief' select /*+ use_index(z,a) */ a from z where a is not null or a is null
