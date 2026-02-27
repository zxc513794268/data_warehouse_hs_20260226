create external table  sahm_dwd.dwd_sas_var_sns_member_df ( 
`id` int COMMENT "主键ID" ,
`member_id` int COMMENT "用户id" ,
`sahm_id` string COMMENT "sahmId" ,
`nick_name` string COMMENT "昵称" ,
`avatars` string COMMENT "头像图" ,
`description` string COMMENT "个人简介" ,
`following` bigint COMMENT "关注数" ,
`followers` bigint COMMENT "粉丝数" ,
`posts` bigint COMMENT "帖子数" ,
`favorites` bigint COMMENT "收藏数" ,
`flag_bit` bigint COMMENT "标志位" ,
`features` string COMMENT "扩展字段" ,
`version` int COMMENT "版本号" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '社区会员表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_var_sns_member_df' 