create external table  sahm_dwd.dwd_sas_pty_member_attention_log_di ( 
`id` int COMMENT "ID" ,
`member_id` int COMMENT "用户id" ,
`category_id` int COMMENT "分类id" ,
`category_level` int COMMENT "分类级别" ,
`oper_type` int COMMENT "行为类型" ,
`settled` int COMMENT "是否记账[0:未记账，1：已记账]" ,
`direction` int COMMENT "变化类型;[0:减少,1:增加]" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" ,
`score` decimal(32,9) COMMENT "分数" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户关注度日志表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pty_member_attention_log_di' 