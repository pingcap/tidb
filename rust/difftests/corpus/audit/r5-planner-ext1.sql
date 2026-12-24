create table t1(a int)
set time_zone='America/New_York'
set time_zone='Europe/Berlin'
explain select * from information_schema.metrics_summary where quantile=0.5 and metrics_name='X'
