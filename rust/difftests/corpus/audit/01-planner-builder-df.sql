create table t(a int not null, b int default 5, c varchar(5) not null, d int primary key, e timestamp default current_timestamp, f enum('x','y') not null, g int not null auto_increment, key(g))
insert into t values(1,2,'q',1,'2020-01-01','y',1),(2,3,'r',2,'2020-01-01','y',2)
update t set a=default where d=99
update t set a=default where d=1
update t set a=default
update t set c=default where d>5
update t set f=default where d=1
update t set g=default where d=1
update t set b=default(a) where d=1
update t set b=default(b)+1 where d=1
update t set d=default where d=50
update t set d=default(d) where d=50
insert into t(a,c,d) values(default,'x',9)
insert into t(a,c,d) values(1,default(c),9)
insert into t(a,c,d,f) values(1,'z',9,default)
insert into t(a,c,d,g) values(1,'z',10,default)
insert into t(a,c,d) values(1,'z',1) on duplicate key update a=default
insert into t(a,c,d) values(1,'z',1) on duplicate key update b=default
insert into t(a,c,d) values(1,'z',1) on duplicate key update f=default
insert into t(a,c,d) values(1,'z',1) on duplicate key update f=default(f), c=default(c)
select d,a,b,c,f from t order by d
select default(a) from t
select default(a) from t where d=99
select default(b) from t
set sql_mode=''
update t set a=default where d=1
show warnings
update t set c=default where d=2
insert into t(a,c,d) values(default,'x',19)
insert into t(d) values(20)
insert into t(d,a) values(21,default(a))
insert into t(a,c,d) values(1,'z',1) on duplicate key update a=default
select d,a,b,c,f from t order by d
prepare s from 'update t set a=default where d=?'
set @x=1
execute s using @x
insert ignore into t(d,a) values(22,default)
update ignore t set a=default where d=2
select d,a,b,c,f from t order by d
