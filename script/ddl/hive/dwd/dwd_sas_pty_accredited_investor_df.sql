create external table  sahm_dwd.dwd_sas_pty_accredited_investor_df ( 
`id` int COMMENT "" ,
`member_id` bigint COMMENT "客户id" ,
`start_time` string COMMENT "开始时间" ,
`end_time` string COMMENT "结束时间" ,
`status` int COMMENT "状态：0-作废，1-正常，2-到期" ,
`features` string COMMENT "json特征：{}" ,
`features_version` int COMMENT "features版本" ,
`updated_by` string COMMENT "更新人：SYSTEM/ADMIN" ,
`updated_time` string COMMENT "更新时间" ,
`created_by` string COMMENT "创建人：SYSTEM/ADMIN" ,
`created_time` string COMMENT "创建时间" ,
`investor_type` int COMMENT "投资者类型[0:未设置，1：个人，2:机构]" ,
`remark` string COMMENT "备注信息" ,
`introducer` string COMMENT "介绍人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '合格投资者表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pty_accredited_investor_df' 