create external table  sahm_dwd.dwd_sas_pub_muster_trade_date_plan_df ( 
`id` int COMMENT "ID" ,
`present_date` string COMMENT "日期" ,
`system_bit` int COMMENT "系统标记" ,
`trade_day_bit` int COMMENT "交易日标记" ,
`trade_half_bit` int COMMENT "半日市标记" ,
`settle_day_bit` int COMMENT "清算日标记" ,
`settled_bit` int COMMENT "清算标记" ,
`flag_bit` int COMMENT "位移标记" ,
`features` string COMMENT "扩展json数据结构" ,
`create_time_utc` string COMMENT "创建时间" ,
`update_time_utc` string COMMENT "修改时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '集合系统日历表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_pub_muster_trade_date_plan_df' 