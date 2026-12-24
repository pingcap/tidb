set @j=cast(1 as json),@s=cast('"1"' as json),@o=cast('{"a":1}' as json)
-- expect-diff: open audit finding
select @j,@s,@o,json_type(@s),json_type(@o),@s='"1"',@s='1',length(@s),json_quote(@s)
-- expect-diff: open audit finding
select json_array(@s,@o),json_object('k',@o)
prepare s from 'select ?,json_type(?),?="1",length(?),json_array(?)'
-- expect-diff: open audit finding
execute s using @s,@s,@s,@s,@s
-- expect-diff: open audit finding
execute s using @o,@o,@o,@o,@o
execute s using @j,@j,@j,@j,@j
create table g as select 1
create table t(v varchar(30),j json)
prepare i from 'insert into t values(?,?)'
execute i using @s,@s
execute i using @o,@o
execute i using @j,@j
select v,j,json_type(j) from t
insert into t values(@s,@s)
select v,j,json_type(j) from t
