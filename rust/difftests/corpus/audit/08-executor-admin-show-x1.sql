create table t(a int, b int, key(b))
analyze table t with 2 buckets
show warnings
