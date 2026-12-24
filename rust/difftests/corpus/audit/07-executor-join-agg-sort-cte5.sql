-- expect-diff: open audit finding
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select /*+ stream_agg() */ count(m) from c
-- expect-diff: open audit finding
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n,count(m),min(m),group_concat(m),any_value(m) from c group by n
-- expect-diff: open audit finding
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n,count(m) over (),lag(m) over (order by n) is null from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(concat(m,'')) from c
-- expect-diff: open audit finding
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select x.n,y.n from c x join c y on x.m=y.m
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n from c order by m desc,n
-- expect-diff: open audit finding
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n from c where m in (select m from c)
