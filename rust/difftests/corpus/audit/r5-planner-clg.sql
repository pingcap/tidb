select conn_id/7 x,count(*) from information_schema.T group by x order by x limit 2
select count(*) from information_schema.T where conn_id/7 is not null
select sum(conn_id/7)>0 from information_schema.T
select count(*) from information_schema.T where conn_id/7>1
select count(*) from information_schema.T where conn_id/3>1
select count(*) from information_schema.T where (query_time*100)/7>=0
select count(*) from information_schema.T where cast(query as json) is not null
select cast(query as json) x,count(*) from information_schema.T group by x
select query from information_schema.T order by length(query) limit 1
select query from information_schema.T order by time+interval 1 day desc limit 1
select conn_id from information_schema.T order by -conn_id limit 1
select conn_id from information_schema.T order by conn_id limit 1
select count(*) from information_schema.T where left(query,6)='select'
select count(*) from information_schema.T where truncate(query_time,1)>=0
select count(*) from information_schema.T where round(query_time,1)>=0
select left(query,6),count(*) from information_schema.T group by left(query,6)
