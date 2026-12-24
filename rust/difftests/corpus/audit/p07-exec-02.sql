create table t(id int, e enum('b','a','1','A') collate utf8mb4_bin)
insert into t values(1,'b'),(2,'a'),(3,'1'),(4,'A')
select group_concat(e order by e) from t
