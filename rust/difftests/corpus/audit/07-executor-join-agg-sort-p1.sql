create table t(id int primary key, bt bit(20), b1 bit(1), b64 bit(64), v varbinary(20), e enum('b','a','1','A'), s set('b','a','1'), z int, d decimal(10,2), bb blob)
insert into t values(1,1,1,1,x'31ff','a','a',1,1.5,x'32ff'),(2,2,0,18446744073709551615,x'00','b','b',1,2.5,x'ff'),(3,2,1,3,'1.5','A','a,b',2,3.5,'7'),(4,null,null,null,null,null,null,2,null,null)
select count(distinct bt) from t
select count(distinct b1) from t
select count(distinct b64) from t
select count(distinct bt,z) from t
select sum(distinct bt),avg(distinct bt),max(distinct bt) from t
select approx_count_distinct(bt) from t
-- expect-diff: open audit finding
select sum(v) from t
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select sum(bb) from t
-- expect-diff: open audit finding
show warnings
select avg(v),std(v),sum(distinct v) from t
show warnings
select sum(v+0) from t
select v+0,cast(v as double),cast(v as signed),cast(v as decimal(10,2)) from t
select x'31ff'+0, cast(x'31ff' as double), sum(x'31ff') from t
select bb+0 from t
select max(v),min(v),bit_or(v),bit_and(bb) from t
select group_concat(e order by e) from t
select group_concat(distinct e order by e) from t
select group_concat(distinct e order by e desc) from t
select group_concat(distinct e,z order by e) from t
select group_concat(distinct s order by s) from t
select group_concat(distinct s order by s+0) from t
select group_concat(s order by s) from t
select group_concat(distinct z order by z) from t
select group_concat(distinct d order by d desc) from t
select group_concat(distinct bt order by bt) from t
select group_concat(bt order by bt desc) from t
select approx_percentile(z,'50') from t
select approx_percentile(z,50.4) from t
select approx_percentile(z,null) from t
select approx_percentile(z,'a') from t
select approx_percentile(z,101) from t
select approx_percentile(z,1e1) from t
select approx_percentile(z,z) from t
select approx_percentile(z,25+25) from t
select approx_percentile(z,true) from t
select approx_percentile(z,x'32') from t
select json_objectagg(v,z) from t
select json_objectagg(e,z) from t where e is not null
select json_objectagg(z,z) from t
select json_objectagg(null,z) from t
select json_arrayagg(v),json_arrayagg(e),json_arrayagg(d),json_arrayagg(bt),json_arrayagg(bb) from t
select sum_int(z) from t
select max_count(z) from t
select count(distinct null) from t
select count(distinct e),count(distinct s),count(distinct e,s) from t
select bit_and(e),bit_or(s),bit_xor(d),bit_or('3a'),bit_xor(1.5) from t
show warnings
select bit_or(-1),bit_and(-1.5),bit_or(18446744073709551615),bit_or(1e30) from t
show warnings
select sum('a') from t
show warnings
select sum('1a'),avg('2b') from t where id<3
show warnings
