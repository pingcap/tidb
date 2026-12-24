set names utf8mb4
create table t(id int primary key, b varbinary(200), s varchar(200), j json, e enum('x','é'), bt bit(16), key(b), key(s))
-- expect-diff: open audit finding
explain select * from t where b=x'ff'
-- expect-diff: open audit finding
explain select * from t where b>x'ff00' and b<x'fffe'
explain select concat(b,x'ff') from t
explain select * from t where concat(b,'')=x'ff'
explain select x'ff', b'11111111' from t
explain select * from t where s='中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文'
-- expect-diff: open audit finding
explain select * from t where concat(s,'')='中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文'
explain select * from t where concat(s,'')='a中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文'
-- expect-diff: open audit finding
explain select * from t where concat(s,'')='ab中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文'
-- expect-diff: open audit finding
explain select concat(s,'ab中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文') from t
-- expect-diff: open audit finding
explain select * from t where j='{"a":"中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文中文"}'
explain select * from t where e='é' or bt=b'1111111111111111'
-- expect-diff: open audit finding
explain select * from t where bt+0=65535 and b like x'ff25'
explain format='verbose' select * from t where concat(b,'')=x'ff'
explain format='brief' select * from t order by concat(b,x'80')
explain select max(concat(b,x'80')) from t group by concat(b,x'81')
explain select row_number() over(partition by concat(b,x'80') order by concat(b,x'81')) from t
explain insert into t(id,b) values(1,x'ff')
explain update t set b=x'ff' where id=1
set tidb_redact_log=marker
explain select * from t where concat(b,'')=x'ff' and s='中'
set tidb_redact_log=on
explain select * from t where concat(b,'')=x'ff' and s='中'
