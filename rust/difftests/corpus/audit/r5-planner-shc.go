-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
RS:10|<nil>;11|<nil>;12|11;13|2;14|<nil>;15|13;16|6;17|6;18|11;19|6;1|2;20|<nil>;21|8;22|<nil>;23|<nil>;24|8;25|6;26|6;27|11;28|6;29|<nil>;2|11;30|6;31|8;32|<nil>;33|8;34|<nil>;35|8;36|<nil>;37|11;38|6;39|2;3|6;40|13;41|2;42|6;43|8;44|13;45|13;46|11;47|<nil>;48|2;49|2;4|11;50|6;51|<nil>;52|13;53|<nil>;54|13;55|6;56|<nil>;57|<nil>;58|<nil>;59|8;5|11;60|2;6|8;7|8;8|13;9|6
RS:            └─Selection|2880.00|cop[tikv]||gt(test.b.x, test.a.x);          └─TableReader|2880.00|root||data:Selection;        └─ShuffleReceiver|48.00|root||;      └─Sort|2880.00|root||test.b.y, test.b.id;    └─Window|2880.00|root||row_number()->Column#33 over(partition by test.b.y order by test.b.id rows between current row and current row);  │ └─TableFullScan|60.00|cop[tikv]|table:a|keep order:true;  └─Shuffle(Probe)|2880.00|root||execution info: concurrency:4, data sources:[TableReader];  ├─TableReader(Build)|60.00|root||data:TableFullScan;StreamAgg|60.00|root||group by:test.a.id, funcs:firstrow(test.a.id)->test.a.id, funcs:max(Column#33)->Column#35;└─Apply|60.00|root||CARTESIAN left outer join, left side:TableReader;└─TableFullScan|3600.00|cop[tikv]|table:b|keep order:false
OK
RS:10|<nil>;11|<nil>;12|11;13|2;14|<nil>;15|13;16|6;17|6;18|11;19|6;1|2;20|<nil>;21|8;22|<nil>;23|<nil>;24|8;25|6;26|6;27|11;28|6;29|<nil>;2|11;30|6;31|8;32|<nil>;33|8;34|<nil>;35|8;36|<nil>;37|11;38|6;39|2;3|6;40|13;41|2;42|6;43|8;44|13;45|13;46|11;47|<nil>;48|2;49|2;4|11;50|6;51|<nil>;52|13;53|<nil>;54|13;55|6;56|<nil>;57|<nil>;58|<nil>;59|8;5|11;60|2;6|8;7|8;8|13;9|6
OK
RS:1|332;2|336;3|335;4|336;5|336;6|336;7|336;8|336
RS:1|681;2|441;3|561;4|441;5|441;6|501;7|501;8|381
RS:1|2721;2|1329;3|2025;4|1329;5|1329;6|1677;7|1677;8|981
OK
RS:1|4;2|6;3|5;4|6;5|6;6|6;7|6;8|6
OK
RS:1|86;2|491;3|233;4|491;5|491;6|378;7|378;8|541
OK
OK
RS:1|2;2|11;3|6;4|11;5|11;6|8;7|8;8|13
