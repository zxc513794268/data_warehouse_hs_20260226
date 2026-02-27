create external table  sahm_dwd.dwd_var_msg_biz_type_df ( 
`id` int COMMENT "ID（业务类型编号）" ,
`description` string COMMENT "业务类型描述" ,
`principal` string COMMENT "负责人" ,
`system_name` string COMMENT "所属系统名" ,
`created_date` string COMMENT "创建时间" ,
`updated_date` string COMMENT "更新时间" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" ,
`category_id` bigint COMMENT "消息业务分类id" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '事件触发业务类型'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_var_msg_biz_type_df' 