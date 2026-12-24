create table s(id int primary key, a enum('1','2'), b int, key(a))
create table w(id varchar(5) primary key, c int)
insert into s values(1,'1',1),(2,'2',2)
insert into w values('1',5),('2',1)
set tidb_opt_enable_hash_join=0
with x as (select 1 as n from w t where t.c > (select min(u.b) from s u where u.a = t.id)) select y.n from x y join x z
select 1 as n from w t where t.c > (select min(u.b) from s u where u.a = t.id)
with x as (select t.id as n from w t left join s u on u.a = t.id) select y.n from x y join x z on y.n=z.n
select t.id as n from w t left join s u on u.a = t.id
with x as (select t.id as n from w t join s u) select count(*) from x y join x z on y.n=z.n
with x as (select t.id as n from w t join s u) select count(*) from x y join x z
with x as (select t.id as n from w t) select count(*) from x y join x z
with x as (select t.c as n from w t) select count(*) from x y join s z
explain format='brief' with x as (select 1 as n from w t where t.c > (select min(u.b) from s u where u.a = t.id)) select y.n from x y join x z
set tidb_opt_enable_hash_join=1
explain format='brief' with x as (select 1 as n from w t where t.c > (select min(u.b) from s u where u.a = t.id)) select y.n from x y join x z
