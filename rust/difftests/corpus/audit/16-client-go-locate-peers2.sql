select count(*) from information_schema.tikv_region_peers where region_id=-1
select count(*) from information_schema.tikv_region_peers where region_id=0
select count(*) from information_schema.tikv_region_peers where region_id='abc'
