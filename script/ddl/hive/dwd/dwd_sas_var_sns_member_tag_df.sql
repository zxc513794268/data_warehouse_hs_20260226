create external table  sahm_dwd.dwd_sas_var_sns_member_tag_df ( 
`id` int COMMENT "主键ID" ,
`member_id` int COMMENT "用户id" ,
`sahm_id` string COMMENT "sahmId" ,
`tag_code` string COMMENT "标签代码" ,
`deleted` int COMMENT "删除状态[0:未删除, 1:已删除]" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户标签表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_var_sns_member_tag_df' 