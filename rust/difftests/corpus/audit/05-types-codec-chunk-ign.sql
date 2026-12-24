create table t(id int primary key,j json,d date,dt datetime,v vector(2),jn json not null,b bigint)
insert ignore into t(id,j,jn) values(1,'','{')
show warnings
insert ignore into t(id,j,jn) values(2,'{"a"','1'),(3,'2','2')
show warnings
insert ignore into t(id,d,jn) values(4,1e0,'1')
-- expect-diff: open audit finding
show warnings
insert ignore into t(id,d,jn) values(5,x'00','1')
insert ignore into t(id,v,jn) values(6,'[1,2,3]','1')
show warnings
insert ignore into t(id,v,jn) values(7,'abc','1')
show warnings
insert ignore into t(id,b,jn) values(8,'[1,2]','1')
insert into t(id,j,d,jn) values(9,'9','2020-01-01','9')
update ignore t set j='x' where id=9
show warnings
update ignore t set d=1e0 where id=9
show warnings
update ignore t set v='[1,2,3]' where id=9
show warnings
update ignore t set v='[1,2]' where id=9
insert ignore into t(id,j,jn) select 10,'bad','1'
show warnings
insert ignore into t(id,jn) values(1,'5') on duplicate key update j='x'
show warnings
select id,j,d,dt,v,jn,b from t order by id
replace into t(id,j,jn) values(11,'x','1')
