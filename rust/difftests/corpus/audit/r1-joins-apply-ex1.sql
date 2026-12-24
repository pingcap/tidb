create table t1(id int primary key, a int, b int, key ia(a))
create table t2(id int primary key, x int, y int)
create table o(k int, v int)
insert into t1 values (1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5)
insert into t2 values (1,1,1),(2,2,2),(3,3,3),(4,4,4)
insert into o values (1,1),(2,2),(3,3),(9,9)
set tidb_opt_hash_join_cost_factor=0.001
set tidb_opt_index_join_cost_factor=0.00001
