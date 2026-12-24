create table g(a int primary key nonclustered, b int, c varchar(20) collate utf8mb4_general_ci, d int, j json, unique key gb(b) global, key gc(c) global, key ld(d), unique key ug(c,b) global) partition by hash(a) partitions 3
insert into g values(1,1,'a',1,'[1,2]'),(2,2,'B',2,'[2]'),(3,3,'c',3,'[]'),(4,null,null,null,null),(5,5,'a ',5,'[5]')
admin cleanup index g gb
select * from g where b=1
select b from g use index(gb) where b>0
select count(*) from g use index(gb)
admin check table g
admin cleanup index g gc
admin cleanup index g ug
admin cleanup index g ld
admin cleanup index g primary
admin check table g
admin recover index g gb
admin recover index g gc
admin recover index g ld
admin recover index g primary
admin check table g
select * from g use index(gb)
select c from g use index(gc)
create table t(a int primary key, b int, c varchar(20) collate utf8mb4_general_ci, j json, vb int as (b+1), key b(b), unique key c(c), key pc(c(2)), key mv((cast(j as signed array))), key vb(vb), key e((b*2)), unique key bc(b,c))
insert into t(a,b,c,j) values(1,1,'abc','[1,2,2]'),(2,2,'Bcd','[2]'),(3,null,null,'[]'),(4,2,'x ',null)
admin cleanup index t b
admin cleanup index t c
admin cleanup index t pc
admin cleanup index t mv
admin cleanup index t vb
admin cleanup index t e
admin cleanup index t bc
admin cleanup index t primary
admin check table t
admin recover index t b
admin recover index t c
admin recover index t pc
admin recover index t mv
admin recover index t vb
admin recover index t e
admin recover index t bc
admin recover index t primary
admin check table t
admin check index t c
admin check index t pc
admin check index t mv
admin check index t b (0,3)
admin check index t c (0,3),(3,10)
admin check index t nosuch
admin recover index t nosuch
admin cleanup index t nosuch
admin check table t, g
admin check table nosuch
admin checksum table t
admin checksum table t,g
create table cl(a varchar(10) collate utf8mb4_general_ci, b int, c int, primary key(a,b) clustered, key c(c), unique key uc(c,a), key a(a(1)))
insert into cl values('A',1,1),('b ',2,2),('c',3,null)
admin cleanup index cl c
admin cleanup index cl uc
-- expect-diff: open audit finding
admin cleanup index cl a
admin cleanup index cl primary
admin recover index cl c
admin recover index cl uc
admin recover index cl a
admin recover index cl primary
admin check table cl
-- expect-diff: open audit finding
admin check index cl c (0,3)
create table u(a bigint unsigned primary key, b int, key b(b))
insert into u values(18446744073709551615,1),(1,2),(9223372036854775808,3)
admin cleanup index u b
admin recover index u b
admin check index u b (0,3)
create table n(b int, key b(b))
insert into n values(1),(2)
admin cleanup index n b
admin recover index n b
admin check index n b (1,3)
create view v as select * from t
admin check table v
-- expect-diff: open audit finding
admin cleanup index v b
-- expect-diff: open audit finding
admin recover index v b
-- expect-diff: open audit finding
admin checksum table v
create temporary table tt(a int, key a(a))
admin check table tt
admin cleanup index tt a
admin recover index tt a
admin check index tt a
begin
insert into n values(3)
admin check table n
admin recover index n b
admin cleanup index n b
select * from n
rollback
select * from n
create table pi(a int, b int, key b(b) where a>1)
insert into pi values(1,1),(2,2)
admin recover index pi b
admin cleanup index pi b
admin check table pi
