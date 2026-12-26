create table t(a int,b int)
create table s(a int,b int)
insert into t values(1,1),(null,2)
insert into s values(1,1)
select (select count(*) from s where abs(t.a)<>4) from t
select (select min(s.a) from s where abs(t.a)<>4) from t
select (select count(*) from s where s.a+abs(t.a)<>4) from t
create table t2(a int,b int,c int)
create table pc(a int,b int,c int)
select 1 from t2 x67 left join t2 x68 on x67.c=x68.c and x68.c in (0) where exists (select x69.a from (select distinct a from pc) x69 where x68.c between 4 and 1 and not (x67.c=(abs(x67.a)*ifnull(x68.b,3))))
create table h(a int,b int,c int)
insert into h values(1,2,1)
prepare p from 'select a from h where c + ? = ? and b in (?,?)'
set @u=18446744073709551615,@n=null,@o=2
execute p using @u,@n,@o,@o
set tidb_opt_enable_semi_join_rewrite=1
create table t1(a int,b int)
select * from (select sum(a) a,b from t1 group by b intersect select a,b from t2) z where z.a>=z.b
select * from t1 where exists(select 1 from t2 where t2.a>t1.a)
set tidb_opt_enable_semi_join_rewrite=0
create table h2x(a int primary key,b int) partition by hash(a) partitions 4
insert into h2x values(1,1),(2,2),(3,3)
prepare s from 'select * from h2x where a in (?,?,?) order by a'
set @a=1,@b=2,@c=3
execute s using @a,@b,@c
execute s using @a,@a,@b
create table n1(a int,b varchar(10),c int,d int,g int,primary key(a,b) clustered,key ic(c),key ig(g))
explain format='brief' select /*+ use_index(x, ig) stream_agg() */ distinct x.a,x.g from n1 x
explain format='brief' select /*+ merge_join(x,y) use_index(x,ic) use_index(y,ig) */ * from n1 x join n1 y on x.a=y.a and x.c=y.g
create table n2(a int primary key,b int,c int not null,unique key uc(c))
begin
insert into n2 values(1,1,1)
explain format='brief' select b,count(distinct c) from n2 group by b
rollback
explain format='brief' select b,count(distinct c) from n2 group by b
create table a1(id int,x int,d varchar(10))
create table a2(id int,a int)
explain format='brief' select a1.id from a1 left join a2 on a1.x>a2.a and a1.d in ('Abd',null,'')
explain format='brief' select a1.id from a1 left join a2 on a1.x=a2.a and a1.d not in ('Abd','')
explain format='brief' select a1.id from a1 left join a2 on a1.x=a2.a and a1.x>5
explain format='brief' select a1.id from a1 right join a2 on a1.x=a2.a and a2.a>5
create table u1(c int unique,d int)
explain format='brief' select * from u1 where c in (null,2)
explain format='brief' select * from u1 where c in (null,2,3)
explain format='brief' select * from u1 where c in (2,2)
create table u2(c int primary key,d int)
explain format='brief' select * from u2 where c in (null,2)
explain format='brief' select * from u2 where c in (2,2)
select /*+ tidb_inlj(x,y) */ * from nosuch x where x.a>=2
select /*+ use_index_merge(x) */ * from nosuch x where x.a>=2
select 1 from t2 where 1/ifnull(t2.b,0) is null
insert into t2 values(1,0,1)
select 1 from t2 where 1/ifnull(t2.b,0) is null
prepare c1 from 'select * from t1 where a > (select max(b) from t2 where t2.a=t1.a and t2.b>?)'
execute c1 using @a
prepare c2 from 'select * from t1 left join t2 on ?=?'
execute c2 using @a,@a
create table dd(id int, k1 int, k2 int)
explain format='brief' select max(null) from t1 group by 'a'
explain format='brief' select k1,max(null) from dd group by 1+1,k1
create table ti(t time,unique key(t))
select * from ti where t=20200101
select - -9223372036854775808
select -(-9223372036854775808) from t1
insert into t1 values(-9223372036854775808,1)
create table bb(a bigint)
insert into bb values(-9223372036854775808)
select -a from bb
create user u1
create table msk(id int primary key,s varchar(20))
insert into msk values(1,'secret')
create masking policy pm on msk(s) as mask_full(s) enable
do (select s from msk where id=1)
do (select max(s) from msk), 1 in (select s from msk)
explain format='verbose' select * from t1 full outer join t2 on t1.a=t2.a
explain format='brief' select /*+ inl_hash_join(x1) */ * from t1 x1 where a>1
explain format='brief' select /*+ use_index_merge(x1) */ * from t1 x1 where a>1
explain format='brief' select 1 from (select * from t1 where false) z limit 1
create table hp(a int,b int,c int,d varchar(5),key iab(a,b),key ic(c))
explain format='brief' select * from hp x where a=1 or a in (2,3)
