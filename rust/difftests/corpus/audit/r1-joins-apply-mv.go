-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
OK
ERR: 8200 GROUP BY expression is not supported in CREATE MATERIALIZED VIEW
ERR: 1690 BIGINT UNSIGNED value is out of range in '(Column#0 - 2)'
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 57 near "complete next now() as select b/7, sum(a-1), count(*) from t group by b/7"
RS:mv1|cnt|bigint;mv1|g|int;mv1|s|decimal(32,2)
RS:3|1.00|1;7|2.00|1
ERR: 1146 Table 'test.mv3' doesn't exist
OK
