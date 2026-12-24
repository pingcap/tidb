create table t(a int, b int, c varchar(10), d decimal(10,2), key(a))
insert into t values(1,2,'a',1.5),(2,3,'b',2.5),(3,null,'A',null),(null,4,null,3.25),(5,1,'c',0),(1,2,'a',1.5)
create table s(a int, b int unsigned, c varchar(10) collate utf8mb4_general_ci, d double, key(b))
insert into s values(1,2,'A',1.5),(2,0,'b',2.5),(3,null,'B',null),(null,4,null,3.25),(7,18446744,'c ',0),(1,3,'a',1.5)
select a,(select b from s where s.a=t.a) from t
select a,(select b from s where s.a=t.a limit 1) is null from t
select a,(select max(b) from s where s.a>t.a),(select count(*) from s where s.a>t.a),(select sum(d) from s where s.b=t.b) from t
set @@session.tidb_enable_parallel_apply=1
select a,(select max(b) from s where s.a>t.a),(select count(*) from s where s.a>t.a),(select sum(d) from s where s.b=t.b) from t
select a,(select b from s where s.a=t.a) from t
select a,a in (select a from s where s.b>t.b),a not in (select a from s where s.b>=t.b),exists(select 1 from s where s.c=t.c) from t
select /*+ no_decorrelate() */ a from t where a > (select /*+ no_decorrelate() */ avg(a) from s where s.b>=t.b)
select /*+ no_decorrelate() */ a from t where a in (select /*+ no_decorrelate() */ a from s where s.b>=t.b)
select a from t where a not in (select /*+ no_decorrelate() */ a from s where s.b>=t.b)
select a from t where (a,b) not in (select a,b from s)
select a from t where (a,b) not in (select a,b from s where a is not null)
select a,(a,b) in (select a,b from s) x,(a,b) not in (select a,b from s where a is not null) y from t
select a from t where a>all(select a from s where a is not null and a<4)
select a,a>all(select a from s),a>any(select a from s),a=any(select a from s),a<>all(select a from s),a<>any(select b from s),a=all(select b from s) from t
select a,a>all(select a from s where 0),a>any(select a from s where 0) from t
select a,c=any(select c from s),c<>all(select c from s where c is not null),c>all(select c from s where c is not null),c<any(select c from s) from t
set @@session.tidb_enable_parallel_apply=0
select a,(select s.b from s where s.a=t.a order by b limit 1,1) from t
select * from t left join lateral (select max(b) m from s where s.a=t.a) x on true
select * from t join lateral (select b m from s where s.a<=t.a order by b desc limit 1) x on true
select t.a,x.m from t left join lateral (select b m from s where s.a<=t.a order by b desc limit 2) x on x.m>t.b
select (select 1 union select 2)
select (select a,b from t)
select a from t where a=(select a from s)
select a from t where (a,b)=(select a,b from s limit 1)
select a from t where a=(select a from s where 0)
insert into t(a) values((select a from s))
update t set b=(select b from s where s.a=t.a)
update t set b=(select max(b) from s where s.a=t.a)
select * from t
delete from t where b=(select b from s where s.a=1)
select sum(a) from t having (select count(*) from s)>1
select a,count(*) from t group by a having (select count(*) from s where s.a=t.a)>0
select t.a,count(*) from t group by t.a order by (select max(b) from s where s.a=t.a),t.a
select max((select max(b) from s where s.a=t.a)) from t
select /*+ hash_agg() */ sum(a+0.0),avg(a),count(a),max(c),min(c),group_concat(c),std(a),variance(a),var_samp(a),stddev_samp(a) from t where 0
select sum(a),avg(a),count(a),max(c),bit_and(a),bit_or(a),bit_xor(a),json_arrayagg(a),json_objectagg('a',a),approx_count_distinct(a),approx_percentile(a,50),any_value(a) from t where 0
select sum(a),count(*) from t where 0 group by b
select json_objectagg(c,a) from t
select json_objectagg(ifnull(c,'n'),a) from t
select json_objectagg(a,b) from t where a is not null
select json_arrayagg(c),json_arrayagg(d) from (select * from t order by a) x
-- expect-diff: open audit finding
select json_objectagg(j,1) from (select cast('{"a":1}' as json) j) x
select max(a) over (partition by b) from t
select sum(9223372036854775807+a*0) from t
-- expect-diff: open audit finding
select sum(d*1e308) from s
-- expect-diff: open audit finding
select sum(1e308) from s
select sum(cast(9223372036854775807 as signed)) from s
select sum(18446744073709551615),avg(18446744073709551615) from s
select sum(99999999999999999999999999999999999999999999999999999999999999999) from s
select avg(99999999999999999999999999999999999999999999999999999999999999999) from s
select approx_percentile(a,0) from t
select approx_percentile(a,101) from t
select approx_percentile(a,50.5) from t
select approx_percentile(a,b) from t
select approx_percentile(c,50),approx_percentile(d,50),approx_percentile(b,50) from t
select approx_percentile(d,1),approx_percentile(d,99),approx_percentile(d,100) from s
set @@session.group_concat_max_len=4
select group_concat(c order by a) from t
show warnings
select group_concat(repeat(c,3) order by a separator '--') from t
show warnings
select c,group_concat(a,b order by a separator '|||') from s group by c
show warnings
select group_concat(distinct c order by c desc) from s
select group_concat(c order by a),group_concat(c order by a desc) from s
select group_concat(c order by a) over () from s
show warnings
insert into t(c) select group_concat(repeat(c,3)) from s
select count(*) from t where c like 'A%'
set @@session.group_concat_max_len=3
show warnings
select @@group_concat_max_len
select group_concat('中文字符')
select group_concat('中文字符' order by 1)
select hex(group_concat('中文字符' order by a)) from t
set @@session.group_concat_max_len=1024
select group_concat(a,null) from t
select group_concat(a separator '') from t
select group_concat(distinct a,b order by b desc,a) from s
select group_concat(c order by 1),group_concat(a,c order by 2,1 desc) from s
select group_concat(c order by 3) from s
select count(distinct a,b),count(distinct a,null),count(distinct c),count(distinct c,d) from s
select a,sum(b) from s group by a with rollup
select grouping(a),a,c,sum(b),count(*),group_concat(c order by b) from s group by a,c with rollup
select /*+ stream_agg() */ grouping(a),a,sum(b) from s group by a with rollup
select grouping(a),a,sum(b) from s group by a with rollup having grouping(a)=1
select grouping(a,c),a,c,max(b) over(partition by a) from s group by a,c with rollup
select a,sum(b) from s group by a with rollup order by a desc
select sum(b) from s group by grouping sets((a),())
-- expect-diff: open audit finding
select sum(distinct a),avg(distinct a),count(distinct a),max(distinct a),group_concat(distinct a),std(distinct a),var_samp(distinct a),bit_xor(distinct a),json_arrayagg(distinct a) from s
-- expect-diff: open audit finding
select bit_xor(distinct a) from s
-- expect-diff: open audit finding
select json_arrayagg(distinct a) from s
select sql_calc_found_rows * from s limit 2
select found_rows()
select sql_big_result a from s group by a
