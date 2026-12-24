create table v(id int primary key, a vector(1), b vector(1))
insert into v values(1,'[3e38]','[3e38]'),(2,'[3e38]','[-3e38]'),(3,'[1]','[2]')
-- expect-diff: open audit finding
select id, vec_negative_inner_product(a,b) from v order by id
-- expect-diff: open audit finding
select id, vec_l1_distance(a,b) from v order by id
-- expect-diff: open audit finding
select id, vec_l2_distance(a,b) from v order by id
select id, vec_cosine_distance(a,b) from v order by id
select id from v order by vec_negative_inner_product(a,b)
select id from v where vec_l1_distance(a,b) > 1e300
select id from v where vec_l1_distance(a,b) = 0
select vec_l1_distance('[3e38]','[-3e38]') > 1e300, concat(vec_l1_distance('[3e38]','[-3e38]')), cast(vec_l1_distance('[3e38]','[-3e38]') as char), vec_l1_distance('[3e38]','[-3e38]') is null
create table d(x double)
-- expect-diff: open audit finding
insert into d select vec_l1_distance(a,b) from v
select * from d
-- expect-diff: open audit finding
select max(vec_l1_distance(a,b)), min(vec_negative_inner_product(a,b)), sum(vec_l1_distance(a,b)) from v
select 1e308*10
select exp(1000)
select vec_l1_distance('[3e38]','[-3e38]')+0, vec_l1_distance('[3e38]','[-3e38]')-vec_l1_distance('[3e38]','[-3e38]')
