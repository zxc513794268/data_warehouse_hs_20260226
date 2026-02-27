create external table  sahm_dwd.dwd_pty_member_message_pref_di ( 
`id` bigint COMMENT "主键" ,
`member_id` int COMMENT "用户id" ,
`pref_type` int COMMENT "偏好类型" ,
`pref_value` string COMMENT "偏好值" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "更新时间" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户消息偏好表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_pty_member_message_pref_di' 