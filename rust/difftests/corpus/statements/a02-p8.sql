create table t1_0 (a int not null, b int not null, c int, d varchar(20), primary key (a) clustered)
create table t1_1 (a int not null, b int, c int, d varchar(20), primary key (a) clustered)
explain select y.b, sum(y.c) from t1_0 x join t1_1 y on x.a = y.d where x.b=63 and y.d = 'bb16' group by y.b
explain select y.b, sum(y.c) from t1_0 x join t1_1 y on x.a = y.d where x.b=63 group by y.b
explain select y.b, sum(y.c) from t1_0 x join t1_1 y on x.a = y.d where x.c=63 and y.d='16' group by y.b
explain select y.b, y.c+1 from t1_0 x join t1_1 y on x.a = y.d where x.b=63 and y.d = 'bb16'
explain select y.b, sum(y.c) from t1_0 x join t1_1 y on x.a = y.a where x.b=63 and y.d = 'bb16' group by y.b
explain select /*+ inl_hash_join(y) */ y.b, sum(y.c), count(*) from t1_0 x join t1_1 y on x.a = y.d where x.b = 63 and y.d = 'bb16' group by y.b
explain select /*+ hash_join(y) */ y.b, sum(y.c), count(*) from t1_0 x join t1_1 y on x.a = y.d where x.b = 63 and y.d = 'bb16' group by y.b
explain select /*+ inl_hash_join(y) */ y.b, sum(y.c), count(*) from t1_0 x join t1_1 y on x.a = y.d where y.d = 'bb16' group by y.b
