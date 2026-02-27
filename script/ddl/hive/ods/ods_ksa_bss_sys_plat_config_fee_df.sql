create external table  sahm_ods.ods_ksa_bss_sys_plat_config_fee_df ( 
`id` bigint COMMENT "" ,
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
`update_time_utc` string COMMENT "修改时间" )
comment 'sys_plat_config_fee(系统平台证券交易费用)'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_bss_sys_plat_config_fee_df' 