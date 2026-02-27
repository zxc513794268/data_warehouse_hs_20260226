create external table  sahm_dwd.dwd_sas_var_saudi_market_data_df ( 
`id` int COMMENT "" ,
`e` string COMMENT "" ,
`ins` string COMMENT "" ,
`s` string COMMENT "" ,
`hd52` string COMMENT "" ,
`ld52` string COMMENT "" ,
`ytdp` string COMMENT "" ,
`at7d` string COMMENT "" ,
`at30d` string COMMENT "" ,
`av7d` string COMMENT "" ,
`av30d` string COMMENT "" ,
`h52` string COMMENT "" ,
`l52` string COMMENT "" ,
`mcap` string COMMENT "" ,
`per` string COMMENT "" ,
`eps` string COMMENT "" ,
`oss` string COMMENT "" ,
`bt` string COMMENT "" ,
`ma50d` string COMMENT "" ,
`ma200d` string COMMENT "" ,
`cfr7` string COMMENT "" ,
`ltp` string COMMENT "" ,
`av5d` string COMMENT "" ,
`at5d` string COMMENT "" ,
`create_time` string COMMENT "" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '沙特市场数据表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_var_saudi_market_data_df' 