create external table  sahm_dwd.dwd_sas_ast_branch_holding_detail_pat_di ( 
`ID` bigint  COMMENT "None" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`EXCHANGE_TYPE` string  COMMENT "市场",
`CURRENCY` string  COMMENT "币种",
`TRADE_DATE` string  COMMENT "None" ,
`FROM_SOURCE_ID` bigint  COMMENT "None" ,
`ACCOUNT_OWNER_ID` bigint  COMMENT "None" ,
`ASSET_ACCOUNT_ID` bigint  COMMENT "None" ,
`MARKET` int  COMMENT "None" ,
`STOCK_ID` bigint  COMMENT "None" ,
`STOCK_CODE` string  COMMENT "None" ,
`STOCK_NAME` string  COMMENT "None" ,
`CUSTODIAN_ID` bigint  COMMENT "None" ,
`CUSTODIAN_NAME` string  COMMENT "None" ,
`BRANCH_ID` bigint  COMMENT "None" ,
`BRANCH_NAME` string  COMMENT "None" ,
`REGISTER_TYPE` int  COMMENT "None" ,
`SETTLE_QUANTITY` decimal(32,9)  COMMENT "None" ,
`SETTLE_T1_QUANTITY` decimal(32,9)  COMMENT "None" ,
`SETTLE_T2_QUANTITY` decimal(32,9)  COMMENT "None" ,
`SETTLE_TN_QUANTITY` decimal(32,9)  COMMENT "None" ,
`SETTLE_OVERDUE_QUANTITY` decimal(32,9)  COMMENT "None" ,
`VERIFY_MD5` string  COMMENT "None" ,
`FLAG_BIT` bigint  COMMENT "None" ,
`FEATURES` string  COMMENT "None" ,
`CREATE_TIME_UTC` string  COMMENT "None" ,
`UPDATE_TIME_UTC` string  COMMENT "None" ,
`MONEY_TYPE` int  COMMENT "None" ,
`BALANCE_LOG_DATE` string  COMMENT "None" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_ast_branch_holding_detail_pat_di' 