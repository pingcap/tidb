select greatest(2.5,20240229123456,101112),least(-1,1.5),greatest(18446744073709551615,-0.5),greatest(2.5,3),coalesce(1,2.5),ifnull(1,2.5),if(1,1,2.5)
set @a=2.5,@b=3,@c='abc',@d='2024-00-00',@e='839:00:00',@f='127.0.0.1'
select greatest(@a,@b),least(@a,1),uncompress(compress(@c)),to_seconds(@d),week(@e),week(@f)
prepare p1 from 'select greatest(?,?),greatest(?,1),least(?,?)'
-- expect-diff: open audit finding
execute p1 using @a,@b,@a,@a,@b
prepare p2 from 'select uncompress(compress(?)),hex(compress(?)),length(compress(?)),uncompressed_length(compress(?))'
execute p2 using @c,@c,@c,@c
execute p2 using @c,@c,@c,@c
@select to_seconds('2024-00-00'),week('839:00:00'),week('127.0.0.1'),weekday('127.0.0.1'),yearweek('839:00:00',null),yearweek('127.0.0.1',0),to_days('2024-00-00'),dayofyear('2024-00-00')
prepare p3 from 'select to_seconds(?),week(?),weekday(?),yearweek(?,0),to_days(?),dayofyear(?),dayofweek(?),weekofyear(?),dayname(?),monthname(?),quarter(?),month(?),last_day(?)'
@execute p3 using @d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d
@execute p3 using @d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d
@execute p3 using @f,@f,@f,@f,@f,@f,@f,@f,@f,@f,@f,@f,@f
create table z(id int primary key,s varchar(30),r varchar(100),b varbinary(100),bl blob)
insert into z values(1,'2024-00-00','abc','abc',null),(2,'0127-00-01','é',x'ff',null),(3,'0000-01-01','','','')
@select to_seconds(s),week(s),weekday(s),yearweek(s,0),to_days(s),dayofyear(s),dayofweek(s),weekofyear(s),dayname(s),monthname(s),quarter(s),month(s),last_day(s) from z order by id
update z set r=to_seconds('2024-00-00') where id=1
update z set r=week(s) where id=2
select r from z where id<3 order by id
update z set b=uncompress(compress(r)) where id=1
update z set bl=compress(r)
select id,hex(uncompress(bl)),uncompressed_length(bl),hex(b) from z order by id
insert into z(id,b) values(9,uncompress(compress('abc')))
select b from z where id=9
select uncompress(compress('abc')),uncompress(compress(concat('a','b')))
prepare p4 from 'insert into z(id,b) values(?,compress(?))'
set @i=20,@v='hello'
-- expect-diff: open audit finding
execute p4 using @i,@v
select uncompress(b) from z where id=20
prepare p5 from 'select uncompress(b) from z where id=?'
execute p5 using @i
prepare p6 from 'select uncompress(?)'
set @z=compress('xyz')
execute p6 using @z
-- expect-diff: open audit finding
prepare p7 from 'select regexp_instr(?,?,1),regexp_substr(?,?,1),regexp_like(?,?),regexp_replace(?,?,?)'
prepare p8 from 'select json_extract(?,?),json_contains(?,?),json_search(?,?,?),json_keys(?),json_set(?,?,?)'
