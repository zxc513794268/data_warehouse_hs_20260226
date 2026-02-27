create external table  sahm_dwd.dwd_sas_trd_member_oper_log_di ( 
`id` int COMMENT "" ,
`member_id` int COMMENT "用户ID" ,
`oper_type` int COMMENT "操作类型" ,
`ip` string COMMENT "IP" ,
`ip_info` string COMMENT "IP信息[域名]" ,
`created_date` string COMMENT "创建时间" ,
`flag_bit` bigint COMMENT "次要状态合并字段" ,
`flag_version` int COMMENT "次要状态乐观锁控制字段" ,
`features` string COMMENT "次要属性合并字段" ,
`features_version` int COMMENT "次要属性乐观锁控制字段" ,
`sell_client` int COMMENT "客户端类型" ,
`sell_channel` int COMMENT "客户端渠道" ,
`client_version` string COMMENT "客户端版本号" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户操作日志'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_trd_member_oper_log_di' 