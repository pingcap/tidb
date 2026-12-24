set @n=1.5,@i=3,@t=2,@s='1.5',@e=1.5e0,@d=1.25,@z=10
select concat(1.5/3),concat(@n/@i),concat(1/3)
prepare p1 from 'select ?/?'
execute p1 using @n,@i
execute p1 using @i,@t
execute p1 using @d,@n
prepare p2 from 'select concat(?/?)'
execute p2 using @n,@i
execute p2 using @i,@t
execute p2 using @d,@n
execute p2 using @s,@i
prepare p3 from 'select concat(1.5/?),concat(?/3),concat(?/?/?),(?/?)*1,concat(avg(?/?))'
execute p3 using @i,@n,@n,@i,@t,@n,@i,@n,@i
create table z(id int primary key,a decimal(10,2),s varchar(40))
insert into z values(1,1.5,'')
prepare p4 from 'update z set s=a/?'
execute p4 using @i
select s from z
prepare p5 from 'update z set s=?/?'
execute p5 using @n,@i
select s from z
prepare p6 from 'select concat(a/?),concat(?/a) from z'
execute p6 using @i,@i
prepare p7 from 'select concat(?*?),concat(?-?),concat(? mod ?),concat(?+0.10),json_array(?/?),concat(cast(? as decimal(10,5))/?),concat(round(?/?,3)),concat(-(?/?))'
execute p7 using @n,@d,@n,@d,@n,@d,@n,@n,@i,@n,@i,@n,@i,@n,@i
prepare p8 from 'select concat(greatest(?,?)),greatest(?,?),concat(least(?,?)),greatest(?,?)+0,concat(coalesce(null,?)),concat(case when ?>1 then ? else ? end)'
execute p8 using @n,@i,@n,@i,@n,@i,@n,@i,@n,@n,@i,@n
prepare p9 from 'insert into z(id,s) values(?,greatest(?,?))'
execute p9 using @i,@n,@i
execute p9 using @t,@i,@n
select id,s from z order by id
prepare q1 from 'select greatest(?,1.5)'
-- expect-diff: open audit finding
execute q1 using @i
