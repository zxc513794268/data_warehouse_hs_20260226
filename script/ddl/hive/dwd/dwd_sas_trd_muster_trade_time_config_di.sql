create external table  sahm_dwd.dwd_sas_trd_muster_trade_time_config_di ( 
`id` int COMMENT "ID" ,
`system_bit` int COMMENT "系统标记" ,
`plate` int COMMENT "板块" ,
`type` bigint COMMENT "证券/期权类型" ,
`period_no` int COMMENT "时间片编号" ,
`period_name` string COMMENT "时间片名称" ,
`start_time` string COMMENT "开始时间" ,
`end_time` string COMMENT "结束时间" ,
`order_new_bit` bigint COMMENT "可下单属性" ,
`order_cancel_bit` bigint COMMENT "可撤单属性" ,
`order_replace_bit` bigint COMMENT "可改单属性" ,
`report_order_new_bit` bigint COMMENT "下单报盘属性" ,
`report_order_cancel_bit` bigint COMMENT "撤单报盘属性" ,
`report_order_replace_bit` bigint COMMENT "改单报盘属性" ,
`status` int COMMENT "状态值" ,
`flag_bit` int COMMENT "位移标记" ,
`features` string COMMENT "扩展son数据结构" ,
`create_time_utc` string COMMENT "创建时间" ,
`update_time_utc` string COMMENT "修改时间" ,
`order_time_in_force_new_bit` bigint COMMENT "可下单时效性" ,
`order_time_in_force_cancel_bit` bigint COMMENT "可撤单时效性" ,
`order_time_in_force_replace_bit` bigint COMMENT "可改单时效性" ,
`report_time_in_force_new_bit` bigint COMMENT "下单报盘时效性" ,
`report_time_in_force_cancel_bit` bigint COMMENT "撤单报盘时效性" ,
`report_time_in_force_replace_bit` bigint COMMENT "改单报盘时效性" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '集合系统时间片配置'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_trd_muster_trade_time_config_di' 