lock tables nope read
-- expect-diff: open audit finding
prepare s from 'lock tables nope read'
create table t(a int)
lock tables t read, nope write
lock tables t as x read
unlock tables
