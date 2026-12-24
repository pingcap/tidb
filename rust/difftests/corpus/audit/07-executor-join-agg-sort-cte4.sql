-- expect-diff: open audit finding
explain with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n,m from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n,m is null,length(m),concat(m,'x'),coalesce(m,'q'),if(m='',1,2) from c
-- expect-diff: open audit finding
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select m,count(*) from c group by m
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(*) from c where m is null
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(*) from c where m is not null
-- expect-diff: open audit finding
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(distinct m) from c
