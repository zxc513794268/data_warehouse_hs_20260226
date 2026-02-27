create external table  sahm_dwd.dwd_sa_pty_score_detail_df ( 
`id` bigint COMMENT "主键" ,
`audit_id` bigint COMMENT "审核id，对应于score_audit_record" ,
`member_id` bigint COMMENT "用户id" ,
`rule_id` bigint COMMENT "规则id" ,
`version` int COMMENT "版本" ,
`data_form` string COMMENT "原始表格数据" ,
`score` decimal(32,9) COMMENT "分数" ,
`score_form` string COMMENT "打分表" ,
`level` int COMMENT "等级" ,
`source_id` bigint COMMENT "来源id" ,
`source_type` int COMMENT "来源类型，1.开户" ,
`source_sub_type` string COMMENT "评分子类型列表" ,
`score_type` int COMMENT "评分类型,1:cra" ,
`ext_json` string COMMENT "扩展信息" ,
`created_date` string COMMENT "创建日期" ,
`created_by` string COMMENT "创建人" ,
`updated_date` string COMMENT "更新日期" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '评分记录详情'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_pty_score_detail_df' 