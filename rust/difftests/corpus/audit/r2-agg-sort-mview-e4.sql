create table q(id int, vb varbinary(20))
insert into q values (1,x'ff'),(2,'a'),(3,'a '),(4,''),(5,null),(6,'a'),(7,x'ff')
select c0,hex(cast(c0 as char)) h,count(*) from (select max(vb) c0 from q group by id) z group by c0
select c0,sum(crc32(hex(cast(c0 as char)))) from (select max(vb) c0 from q group by id) z group by c0
select c0,sum(hex(cast(c0 as char)) is null) from (select max(vb) c0 from q group by id) z group by c0
select c0,sum(crc32(hex(cast(c0 as char)))) from (select /*+ stream_agg() */ max(vb) c0 from q group by id) z group by c0
select hex(cast(vb as char)) h from q order by id
select vb,hex(cast(vb as char)) h from q group by vb
set tidb_enable_vectorized_expression=0
select vb,hex(cast(vb as char)) h from q group by vb
select c0,sum(crc32(hex(cast(c0 as char)))) from (select max(vb) c0 from q group by id) z group by c0
