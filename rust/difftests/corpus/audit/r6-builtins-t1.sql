create table g(a varchar(20), b varchar(20) charset gbk, c varbinary(20))
insert into g values('😉','一',x'ff41'),('ab','ab','ab')
-- expect-diff: open audit finding
select convert(cast(a as char character set gbk) using binary) from g
select hex(cast(a as char character set gbk)) from g
select hex(convert(c using utf8mb4)), hex(convert(c using gbk)) from g
select hex(convert(a using gbk)) from g
select to_base64(cast(a as char character set gbk)) from g
update g set a=convert(cast(a as char character set gbk) using binary)
-- expect-diff: open audit finding
select convert(cast('😉' as char character set gbk) using binary)
select convert(concat(b,'😉') using binary) from g
select hex(ifnull(b,'😉')), convert(if(a='ab',b,'😉') using binary) from g
