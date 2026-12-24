create table a (id int, e enum('b','a'), v varbinary(5), l varchar(5) charset latin1, g char(5) charset gbk, u varchar(5) charset utf8, t text, s set('x'), bl blob)
create view v as select * from a
create view v2 as select max(e) e,max(v) v,max(l) l,max(g) g,max(u) u,max(t) t,concat(l,'a') l2 from a group by l
select column_name,character_set_name,collation_name,column_type from information_schema.columns where table_schema=database()
show full columns from v
show full columns from v2
select charset(e),collation(e),charset(v),collation(v),charset(l),charset(g),charset(max(t)) from a group by e,v,l,g
insert into a values(1,'a','b','c','d','e','f','x','g')
select charset(e),collation(e),charset(v),collation(v),charset(l),collation(g),charset(max(t)),charset(max(e)),charset(max(l)) from (select * from a) x group by e,v,l,g
