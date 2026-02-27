create external table  sahm_dwd.dwd_sas_ast_sys_plat_config_fee_di ( 
`id` bigint COMMENT "" ,
`fee_currency` string  COMMENT "币种",
`EXCHANGE_TYPE` string  COMMENT "市场",
`market` int COMMENT "市场" ,
`fee_name` string COMMENT "费用名称" ,
`fee_type` int COMMENT "费用类别" ,
`fee_code` string COMMENT "费用代码" ,
`fee_name_enum` int COMMENT "费用代码枚举" ,
`operator_id` bigint COMMENT "操作员id" ,
`operator_name` string COMMENT "操作员名称" ,
`login_id` string COMMENT "操作登录用户id" ,
`status` int COMMENT "状态,1：正常，-99:删除" ,
`flag_bit` int COMMENT "位移标记" ,
`features` string COMMENT "" ,
`create_time_utc` string COMMENT "创建时间" ,
`update_time_utc` string COMMENT "修改时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment 'sys_plat_config_fee(系统平台证券交易费用)'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_ast_sys_plat_config_fee_di' 