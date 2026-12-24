create table a1(a int primary key, j json, c int, key mv((cast(j as signed array))) where a > 5)
insert into a1 values(1,'[1,2]',1),(9,'[3]',2)
-- expect-diff: open audit finding
admin check table a1
-- expect-diff: open audit finding
admin check index a1 mv
set tidb_enable_fast_table_check=0
-- expect-diff: open audit finding
admin check table a1
-- expect-diff: open audit finding
admin check index a1 mv
set tidb_enable_fast_table_check=1
create table a2(a int primary key, j json, c int, key k1(c), key mv((cast(j as signed array)), c) )
insert into a2 values(1,'[1,2]',1),(9,'[3]',2),(10,'[]',3),(11,null,4),(12,'[1,1,1]',5)
admin check table a2
admin check index a2 mv
create table a3(a int primary key, j json, c int, key k1(c) where a>5, key mv((cast(j as char(10) array)), c) )
insert into a3 values(1,'["1","2"]',1),(9,'["3"]',2)
-- expect-diff: open audit finding
admin check table a3
admin check index a3 mv
admin check index a3 k1
create table a4(a int primary key, j json, c varchar(10), key mv((cast(j as unsigned array)), c(2)), key k1(c) where a>5)
insert into a4 values(1,'[1,2]','abcd'),(9,'[3]','xyz')
-- expect-diff: open audit finding
admin check table a4
admin check index a4 mv
