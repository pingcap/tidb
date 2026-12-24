set @c='abc',@d='2024-00-00'
prepare p from 'select uncompress(compress(?)), length(compress(?))'
execute p using @c,@c
prepare p2 from 'select to_days(?), to_seconds(?)'
-- expect-diff: open audit finding
execute p2 using @d,@d
