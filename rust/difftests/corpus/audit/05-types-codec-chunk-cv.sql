create table t(id int, a varchar(20), k varchar(20), g varchar(10) charset gbk, b varbinary(10), key(k))
insert into t values(1,'x','y','ǹ',x'ff')
-- expect-diff: open audit finding
select id from t where a=x'ffff'
-- expect-diff: open audit finding
select id from t where k=x'ffff'
select id from t where a=b
-- expect-diff: open audit finding
select id from t where a like x'ffff'
select concat(a,b) from t
-- expect-diff: open audit finding
select concat(a,x'ff') from t
select concat('a',x'ff')
select 'a'=x'ff'
select convert(x'ff' using gbk)
select upper(g) from t
select lower(g) from t
select hex(upper(g)) from t
select convert(convert('ǹ' using gbk) using utf8mb4)
select upper(convert('ǹ' using gbk)) = 'a'
select length(upper(g)) from t
select hex(convert(a using binary)),hex(g) from t where upper(g)='x'
select md5(upper(g)) from t
insert into t(id,b) select 2,upper(g) from t
insert into t(id,a) select 2,upper(g) from t
-- expect-diff: open audit finding
insert into t(id,g) select 2,upper(g) from t
create table u(g varchar(10) charset gbk, h varbinary(10) generated always as (cast(g as binary)))
insert into u(g) values('ǹ')
-- expect-diff: open audit finding
update u set g=upper(g)
