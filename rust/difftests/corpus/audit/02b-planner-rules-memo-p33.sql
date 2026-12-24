select region_id>0, count(*)>0 from information_schema.tikv_region_peers where store_id=-1 group by 1
select count(*)>0 from information_schema.tikv_region_peers
select count(*)>0 from information_schema.tikv_region_peers where region_id=-1
select count(*)>0 from information_schema.tikv_region_peers where region_id=0
select count(*)>0 from information_schema.tikv_region_peers where store_id=0
select count(*)>0 from information_schema.tikv_region_status
select count(*)>0 from information_schema.tikv_store_status
create table k(`key` int)
-- expect-diff: open audit finding
select key from k
select k.key from k
-- expect-diff: open audit finding
select * from k where key=1
create table k2(key int)
select 1 as key
