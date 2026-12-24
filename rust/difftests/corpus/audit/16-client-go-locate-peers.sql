explain format='brief' select * from information_schema.tikv_region_peers where region_id=0
explain format='brief' select * from information_schema.tikv_region_peers where store_id=0
explain format='brief' select * from information_schema.tikv_region_peers where region_id=-1
explain format='brief' select * from information_schema.tikv_region_peers where region_id in (0,5)
explain format='brief' select * from information_schema.tikv_region_peers where region_id='abc'
