create table z(id int primary key,i int,a decimal(10,2),b decimal(10,4),x varchar(100))
insert into z values(1,7,1.5,2.25,''),(2,1,3.5,2.25,'')
select greatest(i,a),least(i,a),greatest(a,b),concat(greatest(i,a)),concat(least(a,b)),greatest(i,1.50),greatest(7,1.50),least(1,2.50),concat(greatest(7,1.50)),coalesce(null,i,a),concat(coalesce(null,i,a)),concat(ifnull(i,a)),concat(if(1,i,a)),concat(case when 1 then i else a end) from z order by id
update z set x=greatest(i,a)
select x from z order by id
update z set x=concat_ws('|',greatest(i,a),least(i,a),greatest(a,b),least(a,b),coalesce(null,i,a),ifnull(i,a),if(1,i,a),greatest(7,1.50),greatest(a,1),least(b,2,1.5))
select x from z order by id
set tidb_enable_vectorized_expression=0
select greatest(i,a),concat(greatest(i,a)),concat(least(a,b)),concat(ifnull(i,a)),length(greatest(i,a)) from z order by id
set tidb_enable_vectorized_expression=1
select concat(greatest(7,1.50)),greatest(7,1.50),length(greatest(1,1.50)),length(least(1,1.50))
select concat(if(1,7,1.50)),concat(ifnull(7,1.50)),concat(coalesce(7,1.50)),concat(case when 1 then 7 else 1.50 end)
insert into z(id,x) values(9,greatest(7,1.50)),(10,if(1,7,1.50))
-- expect-diff: open audit finding
select x from z where id>8 order by id
select greatest(1,2,3.0),least(1,2.0),length(greatest(1,2.00))
