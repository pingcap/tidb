create table t(id int primary key, a int, b int, c varchar(20), d varchar(20), e int, j json, key ia(a), key ib(b), key iac(a,c), key ibd(b,d), key mj((cast(j as signed array))), key mja((cast(j as signed array)),c,d))
insert into t values (1,1,1,'z1','z1',1,'[1,1]'),(2,2,2,null,'y1',1,'[2,2]'),(3,0,3,'y1','x1',3,'[3,3]'),(4,1,0,null,'y1',null,'[4,4]'),(5,2,1,'x1','y1',1,'[0,5]'),(6,0,2,'y1',null,3,'[1,6]'),(7,1,3,'y1',null,2,'[2,0]'),(8,2,0,'x1','y1',null,'[3,1]'),(9,0,1,'y1','y1',1,'[4,2]'),(10,1,2,'x1','y1',2,'[0,3]'),(11,2,3,'y1','y1',3,'[1,4]'),(12,0,0,'z1','y1',2,'[2,5]'),(13,1,1,'y1','y1',null,'[3,6]'),(14,2,2,'z1','x1',3,'[4,0]'),(15,0,3,null,'y1',2,'[0,1]'),(16,1,0,'z1','x1',3,'[1,2]'),(17,2,1,'z1','x1',3,'[2,3]'),(18,0,2,'x1','z1',3,'[3,4]'),(19,1,3,'z1',null,3,'[4,5]'),(20,2,0,'y1',null,null,'[0,6]'),(21,0,1,'y1','x1',3,'[1,0]'),(22,1,2,'x1','z1',null,'[2,1]'),(23,2,3,'x1',null,3,'[3,2]'),(24,0,0,null,'x1',null,'[4,3]'),(25,1,1,'x1','y1',2,'[0,4]'),(26,2,2,'x1','y1',null,'[1,5]'),(27,0,3,'z1','z1',3,'[2,6]'),(28,1,0,null,'x1',3,'[3,0]'),(29,2,1,'z1','x1',null,'[4,1]'),(30,0,2,'x1','y1',3,'[0,2]'),(31,1,3,'z1','y1',3,'[1,3]'),(32,2,0,'z1','x1',3,'[2,4]'),(33,0,1,'z1','z1',2,'[3,5]'),(34,1,2,'x1','y1',3,'[4,6]'),(35,2,3,null,'y1',1,'[0,0]'),(36,0,0,'x1',null,1,'[1,1]'),(37,1,1,'y1','z1',3,'[2,2]'),(38,2,2,null,null,2,'[3,3]'),(39,0,3,'x1','x1',null,'[4,4]'),(40,1,0,'z1','y1',2,'[0,5]'),(41,2,1,'y1',null,1,'[1,6]'),(42,0,2,'y1',null,3,'[2,0]'),(43,1,3,'y1','x1',null,'[3,1]'),(44,2,0,'z1','y1',null,'[4,2]'),(45,0,1,'y1',null,null,'[0,3]'),(46,1,2,'z1',null,3,'[1,4]'),(47,2,3,'z1',null,null,'[2,5]'),(48,0,0,'y1','x1',null,'[3,6]'),(49,1,1,'y1',null,3,'[4,0]'),(50,2,2,'y1','x1',null,'[0,1]'),(51,0,3,'z1','z1',1,'[1,2]'),(52,1,0,'z1','x1',3,'[2,3]'),(53,2,1,'z1','z1',null,'[3,4]'),(54,0,2,'z1','z1',3,'[4,5]'),(55,1,3,'y1','x1',null,'[0,6]'),(56,2,0,'z1','z1',3,'[1,0]'),(57,0,1,null,'z1',3,'[2,1]'),(58,1,2,'z1','z1',3,'[3,2]'),(59,2,3,null,'z1',2,'[4,3]'),(60,0,0,null,'z1',3,'[0,4]'),(61,1,1,'y1','y1',2,'[1,5]'),(62,2,2,'z1',null,3,'[2,6]'),(63,0,3,'x1',null,2,'[3,0]'),(64,1,0,null,'z1',3,'[4,1]'),(65,2,1,'x1','y1',2,'[0,2]'),(66,0,2,null,'y1',2,'[1,3]'),(67,1,3,'y1','x1',null,'[2,4]'),(68,2,0,'y1','y1',1,'[3,5]'),(69,0,1,'y1','x1',3,'[4,6]'),(70,1,2,'y1',null,2,'[0,0]'),(71,2,3,'x1',null,null,'[1,1]'),(72,0,0,'z1',null,1,'[2,2]'),(73,1,1,'y1','y1',3,'[3,3]'),(74,2,2,'x1','z1',null,'[4,4]'),(75,0,3,'z1',null,1,'[0,5]'),(76,1,0,'z1','x1',3,'[1,6]'),(77,2,1,'x1','z1',3,'[2,0]'),(78,0,2,'z1','z1',2,'[3,1]'),(79,1,3,null,null,3,'[4,2]'),(80,2,0,null,'y1',2,'[0,3]'),(81,0,1,null,null,2,'[1,4]'),(82,1,2,'y1','x1',3,'[2,5]'),(83,2,3,'x1',null,1,'[3,6]'),(84,0,0,'z1','y1',3,'[4,0]'),(85,1,1,null,null,null,'[0,1]'),(86,2,2,'y1',null,3,'[1,2]'),(87,0,3,null,null,null,'[2,3]'),(88,1,0,'y1','z1',3,'[3,4]'),(89,2,1,null,'z1',null,'[4,5]'),(90,0,2,'x1','z1',3,'[0,6]'),(91,1,3,null,'z1',2,'[1,0]'),(92,2,0,null,'x1',1,'[2,1]'),(93,0,1,null,'y1',3,'[3,2]'),(94,1,2,'x1','y1',null,'[4,3]'),(95,2,3,'x1',null,3,'[0,4]'),(96,0,0,'y1',null,1,'[1,5]'),(97,1,1,'y1',null,3,'[2,6]'),(98,2,2,'y1','z1',3,'[3,0]'),(99,0,3,null,null,1,'[4,1]'),(100,1,0,'x1','y1',3,'[0,2]'),(101,2,1,'z1','z1',3,'[1,3]'),(102,0,2,'x1',null,3,'[2,4]'),(103,1,3,'z1','y1',1,'[3,5]'),(104,2,0,'x1','z1',null,'[4,6]'),(105,0,1,'x1','y1',1,'[0,0]'),(106,1,2,null,null,null,'[1,1]'),(107,2,3,null,null,null,'[2,2]'),(108,0,0,'y1','z1',null,'[3,3]'),(109,1,1,'x1','z1',1,'[4,4]'),(110,2,2,null,'z1',null,'[0,5]'),(111,0,3,'z1','y1',2,'[1,6]'),(112,1,0,null,null,3,'[2,0]'),(113,2,1,'y1',null,1,'[3,1]'),(114,0,2,'x1','y1',3,'[4,2]'),(115,1,3,'x1','x1',1,'[0,3]'),(116,2,0,'z1',null,1,'[1,4]'),(117,0,1,null,null,1,'[2,5]'),(118,1,2,'x1','x1',2,'[3,6]'),(119,2,3,'x1','y1',3,'[4,0]'),(120,0,0,null,'y1',2,'[0,1]'),(121,1,1,'y1',null,2,'[1,2]'),(122,2,2,'x1','y1',1,'[2,3]'),(123,0,3,'x1',null,1,'[3,4]'),(124,1,0,'z1','x1',1,'[4,5]'),(125,2,1,null,'y1',1,'[0,6]'),(126,0,2,null,'x1',3,'[1,0]'),(127,1,3,null,null,3,'[2,1]'),(128,2,0,'z1','x1',2,'[3,2]'),(129,0,1,'z1','y1',3,'[4,3]'),(130,1,2,'y1','z1',1,'[0,4]'),(131,2,3,'y1','z1',3,'[1,5]'),(132,0,0,'y1','y1',3,'[2,6]'),(133,1,1,null,null,2,'[3,0]'),(134,2,2,'y1','x1',3,'[4,1]'),(135,0,3,'x1','x1',1,'[0,2]'),(136,1,0,'x1',null,2,'[1,3]'),(137,2,1,null,null,null,'[2,4]'),(138,0,2,'z1','x1',1,'[3,5]'),(139,1,3,null,'x1',2,'[4,6]'),(140,2,0,null,'y1',1,'[0,0]'),(141,0,1,'x1',null,2,'[1,1]'),(142,1,2,'y1',null,3,'[2,2]'),(143,2,3,'y1','z1',3,'[3,3]'),(144,0,0,'z1',null,null,'[4,4]'),(145,1,1,'y1','z1',3,'[0,5]'),(146,2,2,null,'z1',1,'[1,6]'),(147,0,3,'y1','y1',null,'[2,0]'),(148,1,0,'x1','x1',1,'[3,1]'),(149,2,1,'x1','y1',2,'[4,2]'),(150,0,2,'y1','x1',null,'[0,3]'),(151,1,3,null,'z1',1,'[1,4]'),(152,2,0,null,null,3,'[2,5]'),(153,0,1,null,'z1',null,'[3,6]'),(154,1,2,null,'x1',2,'[4,0]'),(155,2,3,'y1','y1',1,'[0,1]'),(156,0,0,'z1',null,null,'[1,2]'),(157,1,1,'y1','z1',1,'[2,3]'),(158,2,2,'z1','y1',3,'[3,4]'),(159,0,3,'y1','x1',null,'[4,5]'),(160,1,0,'x1','z1',3,'[0,6]'),(161,2,1,'z1','x1',1,'[1,0]'),(162,0,2,null,null,2,'[2,1]'),(163,1,3,'x1','z1',3,'[3,2]'),(164,2,0,null,'y1',2,'[4,3]'),(165,0,1,'x1','y1',1,'[0,4]'),(166,1,2,'y1','x1',null,'[1,5]'),(167,2,3,'z1','z1',2,'[2,6]'),(168,0,0,null,'z1',3,'[3,0]'),(169,1,1,'x1',null,2,'[4,1]'),(170,2,2,'y1','y1',2,'[0,2]'),(171,0,3,'x1',null,3,'[1,3]'),(172,1,0,'x1',null,1,'[2,4]'),(173,2,1,null,null,2,'[3,5]'),(174,0,2,'x1','x1',3,'[4,6]'),(175,1,3,'x1','x1',2,'[0,0]'),(176,2,0,null,'x1',null,'[1,1]'),(177,0,1,'x1','y1',1,'[2,2]'),(178,1,2,null,null,1,'[3,3]'),(179,2,3,'x1','z1',null,'[4,4]'),(180,0,0,null,'z1',1,'[0,5]'),(181,1,1,'x1','y1',2,'[1,6]'),(182,2,2,null,'y1',2,'[2,0]'),(183,0,3,'x1','z1',1,'[3,1]'),(184,1,0,'x1','y1',1,'[4,2]'),(185,2,1,'y1','x1',null,'[0,3]'),(186,0,2,'z1',null,null,'[1,4]'),(187,1,3,null,'y1',1,'[2,5]'),(188,2,0,'z1',null,2,'[3,6]'),(189,0,1,'x1','y1',3,'[4,0]'),(190,1,2,null,'x1',3,'[0,1]'),(191,2,3,null,'z1',2,'[1,2]'),(192,0,0,'y1','x1',null,'[2,3]'),(193,1,1,'y1','x1',null,'[3,4]'),(194,2,2,'y1','z1',1,'[4,5]'),(195,0,3,null,'y1',1,'[0,6]'),(196,1,0,'y1','z1',3,'[1,0]'),(197,2,1,'x1','x1',null,'[2,1]'),(198,0,2,'z1',null,1,'[3,2]'),(199,1,3,'z1','y1',1,'[4,3]'),(200,2,0,null,'y1',1,'[0,4]')
analyze table t
select  id from t where json_contains(j,'[1,2]') and c not like 'x%' and d not like 'x%' order by id
select  id from t where json_contains(j,'[1,2]') and c not like 'x%' and d is not null order by id
select  id from t where json_contains(j,'[1,2]') and c not like 'x%' and e is not null order by id
select  id from t where json_contains(j,'[1,2]') and c not like 'x%' and not (a is null) order by id
select  id from t where json_contains(j,'[1,2]') and d not like 'x%' and e is not null order by id
select  id from t where json_contains(j,'[1,2]') and d not like 'x%' and c not in ('x1','q') order by id
select  id from t where json_contains(j,'[1,2]') and d not like 'x%' and d not in ('y1','z1') order by id
select  id from t where json_contains(j,'[1,2]') and d not like 'x%' and not (e<=>2) order by id
select  id from t where json_contains(j,'[1,2]') and c not like 'y%' and d is not null order by id
select  id from t where json_contains(j,'[1,2]') and d not like 'z%' and c is not null order by id
select  id from t where json_contains(j,'[1,2]') and d not like 'z%' and e is not null order by id
select  id from t where json_contains(j,'[1,2]') and d not like 'z%' and e not in (1,2) order by id
select  id from t where json_contains(j,'[1,2]') and d not like 'z%' and d not in ('y1','z1') order by id
select  id from t where json_contains(j,'[1,2]') and d not like 'z%' and not (e<=>2) order by id
select  id from t where json_contains(j,'[1,2]') and d not like 'z%' and not (a is null) order by id
select  id from t where json_contains(j,'[1,2]') and c is not null and d is not null order by id
select  id from t where json_contains(j,'[1,2]') and c is not null and c not in ('x1','q') order by id
select  id from t where json_contains(j,'[1,2]') and c is not null and not (a is null) order by id
select  id from t where json_contains(j,'[1,2]') and e not in (1,2) and c not in ('x1','q') order by id
select  id from t where json_contains(j,'[1,2]') and e not in (1,2) and d not in ('y1','z1') order by id
select  id from t where json_contains(j,'[1,2]') and e not in (1,2) and not (a is null) order by id
select  id from t where json_contains(j,'[1,2]') and c not in ('x1','q') and not (e<=>2) order by id
select  id from t where json_contains(j,'[1,2]') and c not in ('x1','q') and c not regexp 'x' order by id
select  id from t where json_contains(j,'[1,2]') and d not in ('y1','z1') and not (e<=>2) order by id
select  id from t where json_contains(j,'[1,2]') and d not in ('y1','z1') and c not regexp 'x' order by id
select  id from t where a=1 and b=1 and c not like 'x%' and d not like 'z%' order by id
select  id from t where a=1 and b=1 and c not like 'x%' and d is not null order by id
select  id from t where a=1 and b=1 and c not like 'x%' and e is not null order by id
select  id from t where a=1 and b=1 and c not like 'x%' and c not in ('x1','q') order by id
select  id from t where a=1 and b=1 and c not like 'x%' and not (a is null) order by id
select  id from t where a=1 and b=1 and c not like 'x%' and c not regexp 'x' order by id
select  id from t where a=1 and b=1 and d not like 'x%' and d is not null order by id
select  id from t where a=1 and b=1 and d not like 'x%' and e not in (1,2) order by id
select  id from t where a=1 and b=1 and d not like 'x%' and not (a is null) order by id
select  id from t where a=1 and b=1 and d not like 'x%' and c not regexp 'x' order by id
select  id from t where a=1 and b=1 and c not like 'y%' and e is not null order by id
select  id from t where a=1 and b=1 and d not like 'z%' and e not in (1,2) order by id
select  id from t where a=1 and b=1 and d not like 'z%' and d not in ('y1','z1') order by id
select  id from t where a=1 and b=1 and d not like 'z%' and not (e<=>2) order by id
select  id from t where a=1 and b=1 and c is not null and e is not null order by id
select  id from t where a=1 and b=1 and c is not null and e not in (1,2) order by id
select  id from t where a=1 and b=1 and c is not null and not (e<=>2) order by id
select  id from t where a=1 and b=1 and c is not null and not (a is null) order by id
select  id from t where a=1 and b=1 and d is not null and d not in ('y1','z1') order by id
select  id from t where a=1 and b=1 and d is not null and not (a is null) order by id
select  id from t where a=1 and b=1 and d is not null and c not regexp 'x' order by id
select  id from t where a=1 and b=1 and e is not null and c not in ('x1','q') order by id
select  id from t where a=1 and b=1 and e is not null and d not in ('y1','z1') order by id
select  id from t where a=1 and b=1 and e not in (1,2) and d not in ('y1','z1') order by id
select  id from t where a=1 and b=1 and e not in (1,2) and not (a is null) order by id
select  id from t where a=1 and b=1 and e not in (1,2) and c not regexp 'x' order by id
select  id from t where a=1 and b=1 and c not in ('x1','q') and d not in ('y1','z1') order by id
select  id from t where (a=1 or b=1) and c not like 'x%' and d not like 'x%' order by id
select  id from t where (a=1 or b=1) and c not like 'x%' and c not like 'y%' order by id
select  id from t where (a=1 or b=1) and c not like 'x%' and d not like 'z%' order by id
select  id from t where (a=1 or b=1) and c not like 'x%' and c not regexp 'x' order by id
select  id from t where (a=1 or b=1) and d not like 'x%' and c is not null order by id
select  id from t where (a=1 or b=1) and d not like 'x%' and e is not null order by id
select  id from t where (a=1 or b=1) and d not like 'x%' and e not in (1,2) order by id
select  id from t where (a=1 or b=1) and d not like 'x%' and d not in ('y1','z1') order by id
select  id from t where (a=1 or b=1) and d not like 'x%' and not (a is null) order by id
select  id from t where (a=1 or b=1) and c not like 'y%' and d not like 'z%' order by id
select  id from t where (a=1 or b=1) and c not like 'y%' and c is not null order by id
select  id from t where (a=1 or b=1) and c not like 'y%' and d is not null order by id
select  id from t where (a=1 or b=1) and c not like 'y%' and c not in ('x1','q') order by id
select  id from t where (a=1 or b=1) and c not like 'y%' and not (a is null) order by id
select  id from t where (a=1 or b=1) and d not like 'z%' and c is not null order by id
select  id from t where (a=1 or b=1) and d not like 'z%' and d is not null order by id
select  id from t where (a=1 or b=1) and d not like 'z%' and e is not null order by id
select  id from t where (a=1 or b=1) and d not like 'z%' and c not in ('x1','q') order by id
select  id from t where (a=1 or b=1) and d not like 'z%' and d not in ('y1','z1') order by id
select  id from t where (a=1 or b=1) and d not like 'z%' and not (e<=>2) order by id
select  id from t where (a=1 or b=1) and d not like 'z%' and not (a is null) order by id
select  id from t where (a=1 or b=1) and c is not null and d is not null order by id
select  id from t where (a=1 or b=1) and c is not null and e is not null order by id
select  id from t where (a=1 or b=1) and c is not null and d not in ('y1','z1') order by id
select  id from t where (a=1 or b=1) and c is not null and not (e<=>2) order by id
select  id from t where (a=1 or b=1) and d is not null and e is not null order by id
select  id from t where (a=1 or b=1) and e is not null and c not in ('x1','q') order by id
select  id from t where (a=1 or b=1) and e is not null and not (e<=>2) order by id
select  id from t where (a=1 or b=1) and e not in (1,2) and c not in ('x1','q') order by id
select  id from t where (a=1 or b=1) and e not in (1,2) and not (e<=>2) order by id
select  id from t where (a=1 or b=1) and c not in ('x1','q') and d not in ('y1','z1') order by id
select  id from t where (a=1 or b=1) and c not in ('x1','q') and not (a is null) order by id
select  id from t where (a=1 or b=1) and c not in ('x1','q') and c not regexp 'x' order by id
select  id from t where (a=1 or b=1) and d not in ('y1','z1') and not (e<=>2) order by id
