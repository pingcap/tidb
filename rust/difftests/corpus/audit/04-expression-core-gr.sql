create table t(a int, b varchar(10), c int, d decimal(10,2))
insert into t values(1,'x',1,1.5),(1,'y',2,2.5),(2,'x',3,null),(null,'x',4,4),(null,null,5,5),(2,'X',6,6)
select a,b,sum(c),grouping(a),grouping(b) from t group by a,b with rollup order by grouping(a),grouping(b),a,b
select a,b,sum(c),grouping(a,b),grouping(b,a) from t group by a,b with rollup order by 4,a,b
select a,b,sum(c) from t group by a,b with rollup having grouping(a,b)=1 order by a
select a,b,count(*) from t group by a,b with rollup having a is null order by b,3
select a+1,b,sum(c),grouping(a+1) from t group by a+1,b with rollup order by 1,2,3
select a,grouping(c) from t group by a with rollup
select grouping(a) from t group by a
select grouping(a) from t
select a,b,c,sum(d),grouping(a,b,c) from t group by a,b,c with rollup order by 5,1,2,3
select grouping(a,b,c,a,b,c) from t group by a,b,c with rollup order by 1
select a,a,sum(c) from t group by a,a with rollup order by 1,3
select a,count(distinct b),count(distinct c),sum(distinct d) from t group by a with rollup order by a,2
select upper(b),grouping(upper(b)) from t group by upper(b) with rollup order by 1,2
select a,b,sum(c) over (partition by a) from (select a,b,sum(c) c from t group by a,b with rollup) s order by 1,2,3
select a,b,rank() over (order by sum(c)) from t group by a,b with rollup order by 1,2,3
select distinct a from t group by a,b with rollup order by a
select a,b,sum(c) from t group by b,a with rollup order by b,a,3
select a,avg(d),max(b),min(b),group_concat(c order by c) from t group by a with rollup order by a,2
select a,sum(c) from t where a=1 group by a with rollup order by a
select a,b,sum(c) from t where a=1 and b='x' group by a,b with rollup order by a,b
select a,sum(c) from t where 1=0 group by a with rollup
select if(grouping(a),'all',a) x,sum(c) from t group by a with rollup order by x,2
select a from t group by a with rollup having sum(c)>5 order by a
select a+0,a from t group by a with rollup order by 1
select isnull(a),a from t group by a with rollup order by 1,2
select ifnull(a,'T'),sum(c) from t group by a with rollup order by 1,2
explain select a,b,sum(c),grouping(a,b) from t group by a,b with rollup
select a,(select max(c) from t t2 where t2.a=t.a) from t group by a with rollup order by 1,2
select a,sum(c) from t group by a with rollup union all select b,1 from t order by 1,2
select grouping(a)+1, grouping(a) and 1, sum(c)+grouping(a) from t group by a with rollup order by 1,2,3
select grouping(a),sum(c) from t group by a with rollup having grouping(a)=1
select a,sum(c) from t group by 1 with rollup order by 1,2
select a as z,sum(c),grouping(z) from t group by z with rollup order by 1,2
select a,b from t group by a,b with rollup order by a desc,b desc
select /*+ hash_agg() */ a,b,sum(c) from t group by a,b with rollup order by 1,2,3
select /*+ stream_agg() */ a,b,sum(c) from t group by a,b with rollup order by 1,2,3
-- expect-diff: open audit finding
select a,any_value(b),any_value(c)>0 from t group by a with rollup order by 1,2
select c,a from t group by a with rollup
