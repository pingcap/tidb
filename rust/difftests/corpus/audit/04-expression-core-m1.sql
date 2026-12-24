create table t(id int, g varchar(20) collate utf8mb4_general_ci, u varchar(20) collate utf8mb4_unicode_ci, l varchar(10) charset latin1, v vector(2))
insert into t values (1,'abc','ABC','abc','[1,2]')
-- expect-diff: open audit finding
select mask_null(g)=u from t
select g=u from t
-- expect-diff: open audit finding
select mask_partial(g,0,0,'x')=u from t
select mask_partial(g,0,0,'x')='ABC' from t
select concat(mask_partial(g,0,0,'x'),u) from t
-- expect-diff: open audit finding
select mask_full(g)=mask_full(u) from t
select mask_null(l)=g from t
select v between '[0,0]' and '[2,2]' from t
select v between v and v from t
-- expect-diff: open audit finding
select group_concat(b'1000001') from t
-- expect-diff: open audit finding
select group_concat(x'41',b'1000001' separator '-') from t
-- expect-diff: open audit finding
select group_concat(distinct x'41') from t
-- expect-diff: open audit finding
select group_concat(0x41 order by 1) from t
select max(x'41'),min(0x4142),any_value(x'41'),count(distinct x'41') from t
select sum(x'41'),avg(b'11') from t
select json_arrayagg(x'41') from t
select v='[1,2]', v<=>'[1,2]', v in ('[1,2]','[3,4]') from t
select case when v='[1,2]' then v end from t
select ifnull(v,'[1,1]') from t
