drop sequence if exists s9
create sequence s9
-- expect-diff: open audit finding
alter sequence s9 increment by -9223372036854775808
