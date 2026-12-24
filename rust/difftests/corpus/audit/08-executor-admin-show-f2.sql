-- expect-diff: open audit finding
select table_name,column_name from information_schema.columns where column_name like '%IA\_%' order by 1,2
