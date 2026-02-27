create external table  sahm_dwd.dwd_sas_agt_money_charge_di ( 
`ID` bigint  COMMENT "None" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`EXCHANGE_TYPE` string  COMMENT "市场",
`CURRENCY` string  COMMENT "币种",
`ACCOUNT_OWNER_ID` bigint  COMMENT "None" ,
`MONEY_TYPE` int  COMMENT "None" ,
`AMOUNT` decimal(32,9)  COMMENT "None" ,
`CLIENT_BANK_NAME` string  COMMENT "None" ,
`CLIENT_BANK_CARD_CODE` string  COMMENT "None" ,
`OUR_BANK_NAME` string  COMMENT "None" ,
`OUR_ACCOUNT_CODE_FROM_BANK` string  COMMENT "None" ,
`DESCRIPTION` string  COMMENT "None" ,
`VERIFY_MD5` string  COMMENT "None" ,
`FLAG_BIT` bigint  COMMENT "None" ,
`FEATURES` string  COMMENT "None" ,
`CREATE_TIME_UTC` string  COMMENT "None" ,
`UPDATE_TIME_UTC` string  COMMENT "None" ,
`ACCOUNT_OWNER_CODE` string  COMMENT "None" ,
`TRADE_DATE` string  COMMENT "None" ,
`FROM_SOURCE_ID` bigint  COMMENT "None" ,
`FROM_SOURCE_TYPE` int  COMMENT "None" ,
`FROM_SOURCE_SUB_TYPE` int  COMMENT "None" ,
`OUR_BANK_ENGLISH_NAME` string  COMMENT "None" ,
`OUR_BANK_SWIFT_CODE` string  COMMENT "None" ,
`CHARGE_TYPE` int  COMMENT "None" ,
`STATUS` int  COMMENT "None" ,
`UNFREEZE_DATE` int  COMMENT "None" ,
`EFFECTIVE_DATE` int  COMMENT "None" ,
`NOTES` string  COMMENT "None" ,
`OUR_ACCOUNT_SHORT_CODE` string  COMMENT "None" ,
`MARKET` int  COMMENT "None" ,
`OPERATOR_ID` bigint  COMMENT "None" ,
`OPERATOR_NAME` string  COMMENT "None" ,
`LOGIN_ID` string  COMMENT "None" ,
`USER_IP1` string  COMMENT "None" ,
`USER_IP2` string  COMMENT "None" ,
`USER_MACHINE_ID` string  COMMENT "None" ,
`USER_MACHINE_TRACE_ID` string  COMMENT "None" ,
`USER_MAC_ADDR` string  COMMENT "None" ,
`BALANCE_LOG_DATE` string  COMMENT "None" ,
`BASE_MONEY_ACCOUNT_ID` bigint  COMMENT "None" ,
`THIRD_RELATE_ID` string  COMMENT "None" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_agt_money_charge_di' 