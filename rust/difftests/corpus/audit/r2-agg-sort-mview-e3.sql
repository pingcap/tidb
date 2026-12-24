create table q(id int, vb varbinary(20))
insert into q values (1,x'ff'),(2,'a'),(3,'a '),(4,''),(5,null),(6,'a')
select id,hex(cast(vb as char)) h, crc32(hex(cast(vb as char))) c from q
-- expect-diff: open audit finding
select sum(crc32(hex(cast(vb as char)))) c from q
select sum(crc32(hex(cast(x as char)))) c from (select max(vb) x from q group by id) z
select crc32(hex(cast(x as char))) c from (select max(vb) x from q group by id) z
