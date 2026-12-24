create table v2 (id int primary key auto_increment, v vector(3), j json, d int)
insert ignore into v2 (v) values ('[1,2]')
show warnings
insert ignore into v2 (v) values ('abc')
show warnings
insert ignore into v2 (v) values (1)
-- expect-diff: open audit finding
show warnings
insert ignore into v2 (j) values ('{')
show warnings
insert into v2 (d) values (1)
update ignore v2 set v='[1]' where d=1
show warnings
update ignore v2 set j='{' where d=1
show warnings
insert ignore into v2 (id,v) values (1,'[1,2,3]') on duplicate key update v='[7]'
show warnings
set sql_mode=''
insert into v2 (v) values ('[1,2]')
show warnings
-- expect-diff: open audit finding
insert into v2 (v) values (x'0101')
-- expect-diff: open audit finding
show warnings
insert into v2 (j) values ('{')
show warnings
select id,v,j,d from v2
