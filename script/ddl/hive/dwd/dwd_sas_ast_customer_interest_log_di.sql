create external table  sahm_dwd.dwd_sas_ast_customer_interest_log_di ( 
`ID` bigint  COMMENT "None" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`CURRENCY` string  COMMENT "币种",
`ACCOUNT_OWNER_ID` bigint  COMMENT "None" ,
`MONEY_TYPE` int  COMMENT "None" ,
`AUTO_PRINCIPAL` decimal(32,9)  COMMENT "None" ,
`AUTO_INTEREST` decimal(32,9)  COMMENT "None" ,
`AUTO_PENALTY` decimal(32,9)  COMMENT "None" ,
`ADJUST_PRINCIPAL` decimal(32,9)  COMMENT "None" ,
`ADJUST_INTEREST` decimal(32,9)  COMMENT "None" ,
`ADJUST_PENALTY` decimal(32,9)  COMMENT "None" ,
`OPERATOR_ACCOUNT` string  COMMENT "None" ,
`ADJUST_FLAG` int  COMMENT "None" ,
`OCCUR_DATE` string  COMMENT "None" ,
`STATUS` int  COMMENT "None" ,
`FEATURES` string  COMMENT "None" ,
`VERIFY_MD5` string  COMMENT "None" ,
`CREATE_TIME` string  COMMENT "None" ,
`UPDATE_TIME` string  COMMENT "None" ,
`AUTO_SHORT_PENALTY` decimal(32,9)  COMMENT "None" ,
`ADJUST_SHORT_PENALTY` decimal(32,9)  COMMENT "None" ,
`MULTIPLIER` int  COMMENT "None" ,
`ACCOUNT_OWNER_NAME` string  COMMENT "None" ,
`ACCOUNT_CATEGORY` int  COMMENT "None" ,
`RATE_ID` bigint  COMMENT "None" ,
`RATE_CODE` string  COMMENT "None" ,
`INTEREST_DAYS` int  COMMENT "None" ,
`CLEAR_DATE` string  COMMENT "None" ,
`AMOUNT_IN_MORTGAGE` decimal(32,9)  COMMENT "None" ,
`AMOUNT_IN_MARKET` decimal(32,9)  COMMENT "None" ,
`AMOUNT_OUT_MARKET` decimal(32,9)  COMMENT "None" ,
`PENALTY_IN_MORTGAGE` decimal(32,9)  COMMENT "None" ,
`PENALTY_IN_MARKET` decimal(32,9)  COMMENT "None" ,
`PENALTY_OUT_MARKET` decimal(32,9)  COMMENT "None" ,
`RATE_NAME` string  COMMENT "None" ,
`ADJUST_BALANCE_LOG_DATE` int  COMMENT "None" ,
`NOTES` string  COMMENT "None" ,
`BASE_MONEY_ACCOUNT_ID` bigint  COMMENT "None" ,
`FLAG_BIT` bigint  COMMENT "None" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_ast_customer_interest_log_di' 