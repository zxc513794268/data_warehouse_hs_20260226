create external table  sahm_dwd.dwd_sas_mkt_object_like_di ( 
`id` bigint COMMENT "主键id" ,
`member_id` bigint COMMENT "用户id" ,
`object_id` bigint COMMENT "内容id" ,
`object_type` int COMMENT "内容类型[1:投教图文内容]" ,
`like_type` int COMMENT "喜欢类型[1:点赞, 2:踩]" ,
`origin` int COMMENT "来源[0:未知 1:app 2:web]" ,
`deleted` int COMMENT "删除状态[0:未删除, 1:已删除]" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户内容喜好表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_mkt_object_like_di' 