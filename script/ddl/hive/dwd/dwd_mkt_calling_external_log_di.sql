create external table  sahm_dwd.dwd_mkt_calling_external_log_di ( 
`id` bigint COMMENT "主键 记录id" ,
`member_coupon_id` bigint COMMENT "用户卡券id" ,
`member_id` bigint COMMENT "用户id" ,
`sahm_id` string COMMENT "用户sahm_id" ,
`coupon_type` int COMMENT "卡券类型" ,
`status` int COMMENT "状态[0:待处理,1:成功,2:失败]" ,
`failed_reason` string COMMENT "失败原因" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" ,
`features` string COMMENT "扩展信息" ,
`features_version` bigint COMMENT "扩展字段版本" ,
`coupon_template_id` bigint COMMENT "卡券模板id" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '调用外部系统日志表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_mkt_calling_external_log_di' 