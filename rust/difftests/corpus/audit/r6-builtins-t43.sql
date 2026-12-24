create sequence sq
create sequence sc cache 3 maxvalue 5
create sequence sd increment -2 cycle minvalue -5 maxvalue 3
select lastval(sq),setval(sq,0),nextval(sq),setval(sq,10),setval(sq,5),nextval(sq),lastval(sq)
-- expect-diff: open audit finding
select nextval(test.sq),next value for sq,next value for test.sq
select nextval(nope)
select nextval(sq.x)
select setval(sq,-5),setval(sq,9223372036854775807),nextval(sq)
select nextval(sc),nextval(sc),nextval(sc),nextval(sc),nextval(sc)
select nextval(sc)
select nextval(sd),nextval(sd),nextval(sd),nextval(sd),nextval(sd),nextval(sd)
select setval(sd,-4),nextval(sd),setval(sd,3),nextval(sd)
create table n(id int primary key default next value for sc2)
create sequence s3
create table m(id int default nextval(s3),b int)
insert into m(b) values(1),(2)
insert into m values(default,3)
update m set b=nextval(s3)
select * from m
-- expect-diff: open audit finding
select setval(s3,'100'),setval(s3,'x')
-- expect-diff: open audit finding
select setval(s3,1.5)
-- expect-diff: open audit finding
select setval(s3,x'ff')
-- expect-diff: open audit finding
select setval(s3,-1),setval(s3,+300),setval(s3,1+1)
set @a=7
-- expect-diff: open audit finding
select setval(s3,@a)
-- expect-diff: open audit finding
select setval(s3,null)
create table t1(a int)
select nextval(t1)
