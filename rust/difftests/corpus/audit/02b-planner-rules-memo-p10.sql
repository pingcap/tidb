create table pr(a int, b int, c int) partition by hash(a) partitions 4
create table z(b int, s int)
insert into pr values (7,-1,1),(3,2,1),(2,0,-1),(null,3,3)
select x.c, y.b, (select 1 from pr p where p.b = y.b) from pr x right join (select count(*) as b from z) y on x.a = y.b
select x.c, y.b, (select count(*) from pr p where p.b = y.b) from pr x right join (select count(*) as b from z) y on x.a = y.b
select x.c, y.b, (select count(*) from pr p where p.b = x.c) from pr x right join (select count(*) as b from z) y on x.a = y.b
select x.c, y.b, (select count(*) from pr p where p.b = x.c) from pr x right join (select 0 as b) y on x.a = y.b
select x.c, y.b, (select count(*) from pr p where p.b = x.c) from pr x right join (select max(b) as b from z) y on x.a = y.b
explain format='brief' select x.c, y.b, (select 1 from pr p where p.b = y.b) from pr x right join (select count(*) as b from z) y on x.a = y.b
