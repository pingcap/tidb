set names utf8mb4
create table u(id int primary key, a varchar(20) collate utf8mb4_unicode_ci, b varchar(20) collate utf8mb4_0900_ai_ci, key(a), key(b))
insert into u values(1,'','' ),(2,'㍻','㍻'),(3,'a㍻','a㍻'),(4,'a','a'),(5,'㍿','㍿'),(6,'中文','中文'),(7,'中','中'),(8,'ab','ab'),(9,'a㍿b','a㍿b')
-- expect-diff: open audit finding
select id, a>'', a<'', a>'a', a<'a', b>'', b<'', b>'a', b<'a' from u order by id
-- expect-diff: open audit finding
select id from u where a>'' order by id
-- expect-diff: open audit finding
select id from u where b>'' order by id
-- expect-diff: open audit finding
select id from u ignore index(a,b) where a>'' order by id
-- expect-diff: open audit finding
select id from u ignore index(a,b) where b>'' order by id
-- expect-diff: open audit finding
select id from u ignore index(a,b) where a<'a' order by id
-- expect-diff: open audit finding
select id from u ignore index(a,b) where b<'a' order by id
select id from u ignore index(a,b) order by a,id
select id from u ignore index(a,b) order by b,id
select id from u use index(a) order by a,id
-- expect-diff: open audit finding
select max(a),min(a),max(b),min(b) from u ignore index(a,b)
-- expect-diff: open audit finding
select greatest('a㍻','a' collate utf8mb4_unicode_ci), least('a㍻','a' collate utf8mb4_0900_ai_ci), strcmp('a㍻','a' collate utf8mb4_unicode_ci)
select x.id,y.id from u x join u y on x.a=y.a order by 1,2
-- expect-diff: open audit finding
select id, row_number() over (order by a) from u ignore index(a,b) order by id
