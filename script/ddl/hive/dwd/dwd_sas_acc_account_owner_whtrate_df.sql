create external table  sahm_dwd.dwd_sas_acc_account_owner_whtrate_df ( 
`ID` bigint  COMMENT "主键" ,
`CLIENT_ID` string  COMMENT "客户号",
`ACCOUNT_OWNER_ID` bigint  COMMENT "用户账号ID" ,
`WHT_RATE` decimal(32,9)  COMMENT "预扣税优惠税率" ,
`BEGIN_BALANCE_DATE` int  COMMENT "开始的营业日时间" ,
`END_BALANCE_DATE` int  COMMENT "结束的营业日时间" ,
`STATUS` int  COMMENT "状态" ,
`FLAG_BIT` bigint  COMMENT "flagBit" ,
`FEATURES` string  COMMENT "扩展" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_acc_account_owner_whtrate_df' 