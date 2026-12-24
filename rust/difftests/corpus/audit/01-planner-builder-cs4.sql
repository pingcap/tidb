create table n3(c int)
insert into n3 values (0),(1),(2),(3)
prepare q1 from "select c from n3 where c in (?,?) order by c"
set @v1_0=1.0,@v1_1=2.0
execute q1 using @v1_0,@v1_1
set @v1_0=1.0,@v1_1=2.0
execute q1 using @v1_0,@v1_1
set @v1_0=1.0,@v1_1=3.0
execute q1 using @v1_0,@v1_1
prepare q2 from "select c from n3 where c in (?,?) order by c"
set @v2_0='a',@v2_1=2.0
execute q2 using @v2_0,@v2_1
prepare q3 from "select c from n3 where c in (?,?) order by c"
set @v3_0='1',@v3_1=2.0
execute q3 using @v3_0,@v3_1
prepare q4 from "select c from n3 where c in (?,?) order by c"
set @v4_0='1x',@v4_1=2.0
execute q4 using @v4_0,@v4_1
prepare q5 from "select c from n3 where c in (?,?) order by c"
set @v5_0=1,@v5_1=2.0
execute q5 using @v5_0,@v5_1
prepare q6 from "select c from n3 where c in (?,?) order by c"
set @v6_0=null,@v6_1=2.0
execute q6 using @v6_0,@v6_1
prepare q7 from "select c from n3 where c in (?,?) order by c"
set @v7_0=2.0,@v7_1='a'
execute q7 using @v7_0,@v7_1
prepare q8 from "select c from n3 where c in (?,?) order by c"
set @v8_0=2.0,@v8_1='3'
execute q8 using @v8_0,@v8_1
prepare q9 from "select c from n3 where c in (?,?) order by c"
set @v9_0=1e0,@v9_1=2.0
execute q9 using @v9_0,@v9_1
prepare q10 from "select c from n3 where c in (?,?) order by c"
set @v10_0=1.5,@v10_1=2.0
execute q10 using @v10_0,@v10_1
prepare q11 from "select c from n3 where c in (?,?) order by c"
set @v11_0=2.0,@v11_1=1.5
execute q11 using @v11_0,@v11_1
prepare q12 from "select c from n3 where c in (?,?) order by c"
set @v12_0=2,@v12_1=1.5
execute q12 using @v12_0,@v12_1
prepare q13 from "select c from n3 where c in (?,?) order by c"
set @v13_0=1,@v13_1=2.0
execute q13 using @v13_0,@v13_1
set @v13_0=1.0,@v13_1=2.0
execute q13 using @v13_0,@v13_1
set @v13_0=1.0,@v13_1=2.0
execute q13 using @v13_0,@v13_1
prepare q14 from "select c from n3 where c in (?,?) order by c"
set @v14_0='1',@v14_1='2'
execute q14 using @v14_0,@v14_1
set @v14_0=1.0,@v14_1=2.0
execute q14 using @v14_0,@v14_1
set @v14_0=1.0,@v14_1=2.0
execute q14 using @v14_0,@v14_1
prepare q15 from "select c from n3 where c in (?,?) order by c"
set @v15_0=1.0,@v15_1='2'
execute q15 using @v15_0,@v15_1
set @v15_0=1.0,@v15_1=2.0
execute q15 using @v15_0,@v15_1
prepare q16 from "select c from n3 where c in (?,?) order by c"
set @v16_0='1',@v16_1=2.0
execute q16 using @v16_0,@v16_1
set @v16_0=1.0,@v16_1=2.0
execute q16 using @v16_0,@v16_1
set @v16_0=3.0,@v16_1=2.0
execute q16 using @v16_0,@v16_1
prepare q17 from "select c from n3 where c in (?,2) order by c"
set @v17_0=1.0
execute q17 using @v17_0
set @v17_0=2.0
execute q17 using @v17_0
set @v17_0='a'
execute q17 using @v17_0
set @v17_0=3.0
execute q17 using @v17_0
prepare q18 from "select c from n3 where c=? order by c"
set @v18_0=1.0
execute q18 using @v18_0
set @v18_0=2.0
execute q18 using @v18_0
set @v18_0='a'
execute q18 using @v18_0
set @v18_0=3.0
execute q18 using @v18_0
prepare q19 from "select c from n3 where c=? or c=? order by c"
set @v19_0='a',@v19_1=2.0
execute q19 using @v19_0,@v19_1
set @v19_0=2.0,@v19_1='a'
execute q19 using @v19_0,@v19_1
set @v19_0=2.0,@v19_1=3.0
execute q19 using @v19_0,@v19_1
prepare q20 from "select c from n3 where c between ? and ? order by c"
set @v20_0='1',@v20_1=2.0
execute q20 using @v20_0,@v20_1
set @v20_0=1.0,@v20_1='2'
execute q20 using @v20_0,@v20_1
set @v20_0=2.0,@v20_1=3.0
execute q20 using @v20_0,@v20_1
prepare q21 from "select c from n3 where c in (?,?,?) order by c"
set @v21_0=1.0,@v21_1=2.0,@v21_2=3.0
execute q21 using @v21_0,@v21_1,@v21_2
set @v21_0='1',@v21_1=2.0,@v21_2=3.0
execute q21 using @v21_0,@v21_1,@v21_2
set @v21_0='1',@v21_1='2',@v21_2=3.0
execute q21 using @v21_0,@v21_1,@v21_2
set @v21_0=3.0,@v21_1='2',@v21_2=1.0
execute q21 using @v21_0,@v21_1,@v21_2
prepare q22 from "select c+0 from n3 where c+0 in (?,?) order by c"
set @v22_0='1',@v22_1=2.0
execute q22 using @v22_0,@v22_1
set @v22_0=1.0,@v22_1=2.0
execute q22 using @v22_0,@v22_1
prepare q23 from "select c,c in (?,?) from n3 order by c"
set @v23_0='1',@v23_1=2.0
execute q23 using @v23_0,@v23_1
set @v23_0=1.0,@v23_1=2.0
execute q23 using @v23_0,@v23_1
set @v23_0=1,@v23_1=2.0
execute q23 using @v23_0,@v23_1
