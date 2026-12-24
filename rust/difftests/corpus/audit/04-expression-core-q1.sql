create table t(id int primary key, f double, r float, d decimal(10,2), j json, e enum('a','b'), st set('a','b'), b bit(8), dt datetime, tm time, y year, v vector(2), s varchar(10))
insert into t values (1,0,0,0,'1','a','a',1,'2020-01-01','10:00:00',2020,'[1,2]','a'),(2,-0e0,-0e0,-1,'"a"','b','b',2,'2021-01-01','-10:00:00',2021,'[3,4]','b')
-- expect-diff: open audit finding
explain format='brief' select * from t where f=-0e0
-- expect-diff: open audit finding
explain format='brief' select * from t where f>-0e0
explain format='brief' select * from t where concat(f,-0e0)='a'
select id,concat(f,-0e0) from t
-- expect-diff: open audit finding
select id from t where concat(-0e0*f,'')='-0'
-- expect-diff: open audit finding
explain format='brief' select id from t where concat(-0e0*f,'')='-0'
explain format='brief' select id from t where j=cast('1' as json)
explain format='brief' select id from t where e='a'
explain format='brief' select id from t where st='a'
explain format='brief' select id from t where st>1
explain format='brief' select id from t where b=1
explain format='brief' select id from t where b>b'10'
explain format='brief' select id from t where dt>'2020-01-01'
explain format='brief' select id from t where tm>'10:00:00'
explain format='brief' select id from t where v=vec_from_text('[1,2]')
explain format='brief' select id from t where vec_l2_distance(v,'[1,2]')<1
explain format='brief' select id from t where s=x'61'
explain format='brief' select id from t where s=b'01100001'
explain format='brief' select id from t where concat(s,st)='a'
explain format='brief' select id from t where concat(s,e)='a'
explain format='brief' select id from t where concat(s,b)='a'
explain format='brief' select id,(select count(*) from t t2 where t2.f=t.f and t2.j=t.j) from t
explain format='brief' select id,(select max(id) from t t2 where concat(t2.s,t.e)='a') from t
explain format='brief' select id,(select max(id) from t t2 where concat(t2.s,t.st)='a') from t
explain format='brief' select id,(select /*+ no_decorrelate() */ max(id) from t t2 where t2.j=t.j) from t
explain format='brief' select id,(select /*+ no_decorrelate() */ max(id) from t t2 where t2.st=t.st) from t
explain format='brief' select id,(select /*+ no_decorrelate() */ max(id) from t t2 where t2.v=t.v) from t
explain format='brief' select id,(select /*+ no_decorrelate() */ max(id) from t t2 where t2.b=t.b) from t
explain format='brief' select id,(select /*+ no_decorrelate() */ max(id) from t t2 where t2.dt=t.dt) from t
select id,(select /*+ no_decorrelate() */ max(id) from t t2 where t2.j=t.j) from t
select id,(select /*+ no_decorrelate() */ max(id) from t t2 where t2.st=t.st) from t
select id,(select /*+ no_decorrelate() */ max(id) from t t2 where t2.v=t.v) from t
select id,(select /*+ no_decorrelate() */ max(id) from t t2 where t2.b=t.b) from t
select id,(select /*+ no_decorrelate() */ max(id) from t t2 where t2.tm=t.tm) from t
select id,(select /*+ no_decorrelate() */ max(id) from t t2 where t2.e=t.e) from t
select id,(select /*+ no_decorrelate() */ max(id) from t t2 where concat(t2.f,'')=concat(t.f,'')) from t
select id,(select /*+ no_decorrelate() */ max(id) from t t2 where concat(t2.r*t.f,'')='-0') from t
explain format='brief' select max(st),min(e),max(b) from t
explain format='brief' select count(*) from t group by st
explain format='brief' select count(*) from t group by e
explain format='brief' select count(*) from t group by b
explain format='brief' select id from t order by st limit 1
explain format='brief' select id from t order by e limit 1
explain format='brief' select id from t order by b limit 1
explain format='brief' select id from t order by s+1 limit 1
explain format='brief' select st,e,b from t where id>1 order by j limit 2
explain format='brief' select id from t where cast(dt as time)>1
explain format='brief' select id from t where dt=timestamp'0000-00-00 00:00:00'
