create external table  sahm_dwd.dwd_sas_ast_short_penalty_detail_di ( 
`ID` bigint  COMMENT "None" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`EXCHANGE_TYPE` string  COMMENT "市场",
`CURRENCY` string  COMMENT "币种",
`BALANCE_LOG_DATE` string  COMMENT "None" ,
`TRADE_DATE` string  COMMENT "None" ,
`ASSET_ACCOUNT_ID` bigint  COMMENT "None" ,
`ACCOUNT_OWNER_ID` bigint  COMMENT "None" ,
`ACCOUNT_OWNER_NAME` string  COMMENT "None" ,
`MARKET` int  COMMENT "None" ,
`STOCK_ID` bigint  COMMENT "None" ,
`STOCK_CODE` string  COMMENT "None" ,
`STOCK_NAME` string  COMMENT "None" ,
`AUTO_SHORT_QTY` bigint  COMMENT "None" ,
`ADJUST_SHORT_QTY` bigint  COMMENT "None" ,
`AUTO_SHORT_PENALTY` decimal(32,9)  COMMENT "None" ,
`ADJUST_SHORT_PENALTY` decimal(32,9)  COMMENT "None" ,
`SHORT_INTEREST_RATE` decimal(32,9)  COMMENT "None" ,
`SHORT_INTEREST_TYPE` int  COMMENT "None" ,
`INIT_SHORT_MARGIN_RATIO` decimal(32,9)  COMMENT "None" ,
`SHORT_INTEREST_DAYS` int  COMMENT "None" ,
`STATUS` int  COMMENT "None" ,
`FLAG_BIT` bigint  COMMENT "None" ,
`FEATURES` string  COMMENT "None" ,
`CREATE_TIME_UTC` string  COMMENT "None" ,
`UPDATE_TIME_UTC` string  COMMENT "None" ,
`CLOSE_PRICE` decimal(32,9)  COMMENT "None" ,
`FEE_BASIC` bigint  COMMENT "None" ,
`ADJUST_BALANCE_LOG_DATE` int  COMMENT "None" ,
`MONEY_TYPE` bigint  COMMENT "None" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_ast_short_penalty_detail_di' 