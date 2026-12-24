create table n3(id int primary key, c int, y year)
insert into n3 values (0,0,2000),(1,1,2001),(2,2,2002),(3,3,2003)
set @a=2.0,@b=3.0
prepare s from "delete from n3 where id in (?,?)"
execute s using @a,@b
select * from n3
insert ignore into n3 values (0,0,2000),(1,1,2001),(2,2,2002),(3,3,2003)
prepare s from "update n3 set c=c+100 where id in (?,?)"
execute s using @a,@b
select * from n3
prepare s from "select id from n3 where id in (?,?) order by id"
execute s using @a,@b
set @a=date'2020-01-01',@b=2.0
execute s using @a,@b
prepare s from "select id from n3 where (id,id) in ((?,?),(?,?)) order by id"
set @a=2.0,@b=3.0
execute s using @a,@a,@b,@b
prepare s from "select id from n3 where id=? and c in (?,?)"
execute s using @a,@a,@b
prepare s from "select id from n3 where id not in (?,?) order by id"
execute s using @a,@b
prepare s from "select case id when ? then 'x' when ? then 'y' end from n3 order by id"
execute s using @a,@b
prepare s from "select field(id,?,?), interval(id,?,?), nullif(id,?), id between ? and ? from n3 order by id"
execute s using @a,@b,@a,@b,@b,@a,@b
prepare s from "select id from n3 where id>=? and id<=? order by id"
execute s using @a,@b
prepare s from "select id from n3 where y in (?,?) order by id"
set @a=2002.0,@b='2003'
execute s using @a,@b
set @a='2002',@b=2003.0
execute s using @a,@b
