-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:TableReader_5|3.00|95.81|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|103.27|root||data:TableFullScan_9;Projection_5|3.00|356.09|root||test.z.id;└─Sort_7|3.00|355.79|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|90.01|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|97.47|root||data:TableFullScan_9;Projection_5|3.00|345.89|root||test.z.bt;└─Sort_7|3.00|345.59|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|89.47|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|96.94|root||data:TableFullScan_9;Projection_5|3.00|344.96|root||test.z.da;└─Sort_7|3.00|344.66|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|89.47|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|96.94|root||data:TableFullScan_9;Projection_5|3.00|344.96|root||test.z.dt;└─Sort_7|3.00|344.66|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|89.47|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|96.94|root||data:TableFullScan_9;Projection_5|3.00|344.96|root||test.z.tm;└─Sort_7|3.00|344.66|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|89.47|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|96.94|root||data:TableFullScan_9;Projection_5|3.00|344.96|root||test.z.y;└─Sort_7|3.00|344.66|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|90.01|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|97.47|root||data:TableFullScan_9;Projection_5|3.00|345.89|root||test.z.e;└─Sort_7|3.00|345.59|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|90.01|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_9|3.00|97.47|root||data:TableFullScan_8;Projection_5|3.00|345.89|root||test.z.st;└─Sort_6|3.00|345.59|root||test.z.v;└─TableFullScan_8|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|89.47|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|96.94|root||data:TableFullScan_9;Projection_5|3.00|344.96|root||test.z.f;└─Sort_7|3.00|344.66|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|89.47|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|96.94|root||data:TableFullScan_9;Projection_5|3.00|344.96|root||test.z.d;└─Sort_7|3.00|344.66|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|90.60|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:Sort_4|3.00|340.17|root||test.z.v;└─TableFullScan_7|3.00|1247.08|cop[tikv]|table:z|keep order:false;└─TableReader_8|3.00|90.60|root||data:TableFullScan_7
RS:TableReader_5|3.00|95.81|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|103.27|root||data:TableFullScan_9;Projection_5|3.00|356.09|root||test.z.u;└─Sort_7|3.00|355.79|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|498.15|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|505.61|root||data:TableFullScan_9;Projection_5|3.00|1063.23|root||test.z.j;└─Sort_7|3.00|1062.93|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:Projection_6|3.00|108.78|root||test.z.g;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false;└─TableReader_5|3.00|108.48|root||data:TableFullScan_4
RS:    └─TableReader_9|3.00|115.94|root||data:TableFullScan_8;  └─Projection_10|3.00|116.54|root||test.z.v, test.z.g;Projection_5|3.00|369.36|root||test.z.g;└─Sort_6|3.00|369.06|root||test.z.v;└─TableFullScan_8|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|89.47|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|96.94|root||data:TableFullScan_9;Projection_5|3.00|344.96|root||test.z.fl;└─Sort_7|3.00|344.66|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|498.15|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|505.61|root||data:TableFullScan_9;Projection_5|3.00|1063.23|root||test.z.bl;└─Sort_7|3.00|1062.93|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|96.34|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|103.80|root||data:TableFullScan_9;Projection_5|3.00|357.32|root||test.z.bt, test.z.da;└─Sort_7|3.00|356.73|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|96.87|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_9|3.00|104.33|root||data:TableFullScan_8;Projection_5|3.00|358.26|root||test.z.e, test.z.st;└─Sort_6|3.00|357.66|root||test.z.v;└─TableFullScan_8|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|108.48|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_9|3.00|115.94|root||data:TableFullScan_8;Projection_5|3.00|378.66|root||test.z.id, test.z.g;└─Sort_6|3.00|378.06|root||test.z.v;└─TableFullScan_8|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:Projection_3|3.00|103.87|root||test.z.u, test.z.v;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false;└─TableReader_5|3.00|103.27|root||data:TableFullScan_4
RS:  └─TableReader_8|3.00|103.27|root||data:TableFullScan_7;Sort_4|3.00|357.94|root||test.z.v;└─Projection_6|3.00|103.87|root||test.z.u, test.z.v;└─TableFullScan_7|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:TableReader_5|3.00|504.48|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1247.08|cop[tikv]|table:z|keep order:false
RS:  └─TableReader_10|3.00|511.94|root||data:TableFullScan_9;Projection_5|3.00|1074.66|root||test.z.d, test.z.j;└─Sort_7|3.00|1074.06|root||test.z.v;└─TableFullScan_9|3.00|1247.08|cop[tikv]|table:z|keep order:false
OK
RS:TableReader_5|3.00|95.72|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1245.79|cop[tikv]|table:z|keep order:false
OK
RS:TableReader_5|3.00|95.64|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1244.59|cop[tikv]|table:z|keep order:false
OK
RS:TableReader_5|3.00|95.56|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1243.39|cop[tikv]|table:z|keep order:false
OK
RS:TableReader_5|3.00|95.48|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1242.17|cop[tikv]|table:z|keep order:false
OK
RS:TableReader_5|3.00|95.39|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1240.84|cop[tikv]|table:z|keep order:false
OK
RS:TableReader_5|3.00|95.31|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1239.50|cop[tikv]|table:z|keep order:false
OK
RS:TableReader_5|3.00|95.22|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1238.26|cop[tikv]|table:z|keep order:false
OK
RS:TableReader_5|3.00|95.14|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1237.01|cop[tikv]|table:z|keep order:false
OK
RS:TableReader_5|3.00|87.74|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1126.08|cop[tikv]|table:z|keep order:false
OK
RS:TableReader_5|3.00|87.59|root||data:TableFullScan_4;└─TableFullScan_4|3.00|1123.70|cop[tikv]|table:z|keep order:false
OK
RS:TableReader_5|3.00|61.77|root||data:TableFullScan_4;└─TableFullScan_4|3.00|736.47|cop[tikv]|table:z|keep order:false
OK
RS:TableReader_5|3.00|58.48|root||data:TableFullScan_4;└─TableFullScan_4|3.00|687.06|cop[tikv]|table:z|keep order:false
