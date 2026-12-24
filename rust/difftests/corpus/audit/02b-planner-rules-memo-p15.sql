create table p(id int, a varchar(10) collate utf8mb4_unicode_ci)
create table q(id int, a varchar(10) collate utf8mb4_0900_ai_ci)
-- expect-diff: open audit finding
select * from p join q using(a)
-- expect-diff: open audit finding
select * from p natural join q
select * from p join q on p.a=q.a
select * from p where a in (select a from q)
select * from p where a not in (select a from q)
-- expect-diff: open audit finding
select a from p except select a from q
-- expect-diff: open audit finding
select a from p intersect select a from q
select * from p where a = any(select a from q)
-- expect-diff: open audit finding
select * from p where a <> any(select a from q)
-- expect-diff: open audit finding
select * from p where a <> all(select a from q)
select * from p where a > all(select a from q)
select * from p where (id,a) in (select id,a from q)
-- expect-diff: open audit finding
select * from p where a <> (select max(a) from q)
select a from p union select a from q
-- expect-diff: open audit finding
select * from p,q where p.a <> q.a
select * from p join q on p.a<=>q.a
select * from p where a = (select a from q)
select case a when (select a from q) then 1 end from p
-- expect-diff: open audit finding
select * from p join q using(id,a)
