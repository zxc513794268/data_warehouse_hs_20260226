create external table  sahm_dwd.dwd_sas_acc_customer_asset_account_df ( 
`id` bigint COMMENT "pk" ,
`member_id` bigint COMMENT "用户id" ,
`bss_account` string COMMENT "bss客户号" ,
`fund_account` string COMMENT "资金号" ,
`asset_account` string COMMENT "证券账号/资产账号" ,
`market_flag` int COMMENT "市场" ,
`flag_bit` bigint COMMENT "flagBit[]" ,
`flag_bit_version` int COMMENT "flagBit版本" ,
`status` int COMMENT "状态[0-无效 1-正常]" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建日期" ,
`updated_by` string COMMENT "更新人" ,
`updated_date` string COMMENT "更新日期" ,
`third_account` string COMMENT "第三方证券账户id" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户证券账号表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_acc_customer_asset_account_df' 