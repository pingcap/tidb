create table t (a int, y year, d decimal(10,3), d0 decimal(10,0))
insert into t values (1,2000,1,1)
create view w as select y, y+0 y0, y+1 y1, y*2 y2, y/2 y3, -y y4, ifnull(y,1) y5, coalesce(y) y6, max(y) over () y7, sum(y) over () y8, avg(d) over () y9, avg(d0) over () y10, cast(y as decimal) y11, y div 2 y12, y%3 y13 from t
-- expect-diff: open audit finding
desc w
