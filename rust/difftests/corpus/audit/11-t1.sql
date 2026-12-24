create table z(a int primary key, b int, key(b))
insert into z values (1,1),(2,2)
analyze table z all columns with 2 topn, 3 buckets
