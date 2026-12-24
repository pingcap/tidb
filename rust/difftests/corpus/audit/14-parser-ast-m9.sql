show collation
show character set
select * from information_schema.collations
select * from information_schema.character_sets
select * from information_schema.collation_character_set_applicability
select tidb_parse_tso(1)
select /*+ foo */ 1
select word from information_schema.keywords where reserved=1
