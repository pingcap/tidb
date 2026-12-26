create table p(id int primary key,a int,c int,key(c))
insert into p values (1,1,1),(2,2,1),(3,3,3),(4,4,null)
explain format='brief' with x as (select id from p t where t.id = (select min(u.id) from p u where t.c = u.id)) select * from x y join x z on y.id=z.id
explain format='brief' select id from p t where t.id = (select min(u.id) from p u where t.c = u.id)
explain format='brief' select id from p t where t.id = (select sum(u.id) from p u where t.c = u.id)
explain with x as (select id from p t where t.id = (select sum(u.id) from p u where t.c = u.id)) select * from x y join x z on y.id=z.id
create table t2_0 (a int not null, b int, c int, d varchar(20), j json, primary key (a, b) clustered, key i0 (c), key i1 (c, d), key i2 (b), key i3 (d(2), b))
explain format='brief' select x.c, x.a, max(x.b), count(*) from t2_0 x where x.a = 25 and x.c between 159 and 172 group by x.c, x.a
create table t3_1 (a int not null, b int not null, c int, d varchar(20), primary key (d, a) clustered, key i0 (d(2), b))
insert into t3_1 values(1,1,1,'aa1'),(2,2,2,'xb2'),(3,3,3,'zc3'),(4,4,4,'ba13'),(5,5,5,'qq')
analyze table t3_1
explain format='brief' select /*+ use_index_merge(x) */ x.a, x.d, x.b, x.c from t3_1 x where ((x.d is null or x.d in ('aa1', 'xb2', 'zc3')) or x.d = 'ba13') order by x.b
create table t1_0 (a int not null, b int not null, c int, d varchar(20), primary key (a) clustered, key i0 (a, c), key i1 (c), key i2 (c, b))
create table t1_1 (a int not null, b int, c int, d varchar(20), j json, primary key (a) clustered, key i0 (c, d), key i1 (b, c), key i2 (d(2)), unique key u (a, b))
explain select /*+ use_index_merge(x), inl_hash_join(y) */ y.b, sum(y.c), count(*) from t1_0 x right join t1_1 y on x.a = y.d where x.b = 63 and y.d = 'bb16' group by y.b
explain select /*+ inl_hash_join(y) */ y.b, sum(y.c), count(*) from t1_0 x join t1_1 y on x.a = y.d where x.b = 63 and y.d = 'bb16' group by y.b
explain select /*+ inl_hash_join(y) */ y.b, sum(y.c), count(*) from t1_0 x join t1_1 y on x.a = y.d group by y.b
explain select y.b, sum(y.c), count(*) from t1_1 y where y.d='b' group by y.b
create table s1(a int,b int,c int,e int,key ia(a),key iab(a,b))
create table s2(a int,b int,c int,e int,key ia(a),key iab(a,b))
explain format='brief' select * from s1 where a in (select a from s2 where (a,b)>(36,7)) and s1.e is null
explain format='brief' select /*+ inl_join(s2) */ * from s1 join s2 on s1.a=s2.a where (s2.a,s2.b)>(36,7)
create table t4_0 (a int not null, b int, c int, d varchar(20), primary key (d, a) clustered, key i0 (c, b), key i1 (d(2)), key i2 (d), unique key u (a, c))
create table t4_1 (a int not null, b int not null, c int, d varchar(20), primary key (a) clustered, key i0 (b), key i1 (d) global, unique key u (a, c) global) partition by hash (a) partitions 4
explain format='brief' select /*+ inl_hash_join(y) */ x.d, y.a, min(y.b), count(*) from t4_0 x join t4_1 y on x.a = y.b where x.b <> 0 and x.a in (93, 118, 3, 124) group by x.d,y.a
