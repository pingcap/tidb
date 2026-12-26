create table t1_0 (a int not null, b int not null, c int, d varchar(20), primary key (a) clustered, key i0 (a, c), key i1 (c), key i2 (c, b))
create table t1_1 (a int not null, b int, c int, d varchar(20), primary key (a) clustered, key i0 (c, d), key i1 (b, c), key i2 (d(2)), unique key u (a, b))
create table y0 (a int not null, b int, c int, d varchar(20), primary key (a) clustered)
create table x0 (a int not null, b int not null, c int, d varchar(20), primary key (a) clustered)
create table x1 (a int not null, b int not null, c int, d varchar(20), primary key (a) clustered, key i0 (a, c))
create table x2 (a int not null, b int not null, c int, d varchar(20), primary key (a) clustered, key i2(c,b))
explain select y.b, sum(y.c) from t1_0 x join y0 y on x.a = y.d where x.b = 63 and y.d = 'bb16' group by y.b
explain select y.b, sum(y.c) from x0 x join t1_1 y on x.a = y.d where x.b = 63 and y.d = 'bb16' group by y.b
explain select y.b, sum(y.c) from x1 x join y0 y on x.a = y.d where x.b = 63 and y.d = 'bb16' group by y.b
explain select y.b, sum(y.c) from x2 x join y0 y on x.a = y.d where x.b = 63 and y.d = 'bb16' group by y.b
explain select x.b, sum(x.a) from x1 x where x.b = 63 group by x.b
explain select x.b, sum(x.a) from x2 x where x.b = 63 group by x.b
explain select y.b, sum(y.c) from t1_1 y where y.d = 'bb16' group by y.b
