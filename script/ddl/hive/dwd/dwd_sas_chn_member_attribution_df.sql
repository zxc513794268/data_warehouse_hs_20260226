create external table  sahm_dwd.dwd_sas_chn_member_attribution_df ( 
`id` bigint COMMENT "主键ID" ,
`member_id` bigint COMMENT "用户ID" ,
`channel_type` int COMMENT "渠道类型 [1. 自然渠道，2. 非自然渠道]" ,
`channel_ad` int COMMENT "0/1 是否广告渠道" ,
`channel_id` bigint COMMENT "渠道号" ,
`deleted` int COMMENT "作废/删除 0: false, 1: true，default 0" ,
`remark` string COMMENT "备注信息，哪触发的" ,
`attribution_time` string COMMENT "归因触发时间" ,
`features` string COMMENT "扩展信息，开户邀请，注册邀请 标识" ,
`features_version` int COMMENT "乐观锁版本号" ,
`created_by` string COMMENT "创建时间" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户归因记录表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_chn_member_attribution_df' 