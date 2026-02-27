create external table  sahm_dwd.dwd_sas_agt_settle_margin_ratio_di ( 
`ID` bigint  COMMENT "None" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`CURRENCY` string  COMMENT "币种",
`BALANCE_LOG_DATE` string  COMMENT "None" ,
`TRADE_DATE` string  COMMENT "None" ,
`MARGIN_RATIO_ID` int  COMMENT "None" ,
`MARKET` int  COMMENT "None" ,
`STOCK_ID` int  COMMENT "None" ,
`STOCK_CODE` string  COMMENT "None" ,
`STOCK_NAME` string  COMMENT "None" ,
`FINANCING_LIMIT` decimal(32,9)  COMMENT "None" ,
`MARGIN_RATIO` decimal(32,9)  COMMENT "None" ,
`PRICE_CEILING` decimal(32,9)  COMMENT "None" ,
`MARGIN_CTRL_TYPE` int  COMMENT "None" ,
`OPERATOR_ID` int  COMMENT "None" ,
`OPERATOR_NAME` string  COMMENT "None" ,
`LOGIN_ID` string  COMMENT "None" ,
`OPERATION_TIME` string  COMMENT "None" ,
`NOTES` string  COMMENT "None" ,
`EFFECTIVE_DATE` string  COMMENT "None" ,
`EXPIRATION_DATE` string  COMMENT "None" ,
`MONEY_TYPE` int  COMMENT "None" ,
`MARGIN_SWITCH` int  COMMENT "None" ,
`INIT_MARGIN_RATIO` decimal(32,9)  COMMENT "None" ,
`KEEP_MARGIN_RATIO` decimal(32,9)  COMMENT "None" ,
`SETTLE_MARGIN_RATIO` int  COMMENT "None" ,
`SHORT_SWITCH` int  COMMENT "None" ,
`INIT_SHORT_MARGIN_RATIO` decimal(32,9)  COMMENT "None" ,
`KEEP_SHORT_MARGIN_RATIO` decimal(32,9)  COMMENT "None" ,
`SHORT_INTEREST_RATE` decimal(32,9)  COMMENT "None" ,
`IB_SHORT_INTEREST_RATE` decimal(32,9)  COMMENT "None" ,
`SHORT_REMAINING_QUANTITY` decimal(32,9)  COMMENT "None" ,
`ACCOUNT_MARGIN_LIMIT_QUANTITY` decimal(32,9)  COMMENT "None" ,
`SHORT_INTEREST_DAYS` int  COMMENT "None" ,
`SHORT_INTEREST_TYPE` int  COMMENT "None" ,
`DATA_STATUS` int  COMMENT "None" ,
`FEATURES` string  COMMENT "None" ,
`CREATE_TIME` string  COMMENT "None" ,
`UPDATE_TIME` string  COMMENT "None" ,
`SHORT_MARGIN_RATIO` decimal(32,9)  COMMENT "None" ,
`SECURITY_STATUS` int  COMMENT "None" ,
`MODE_TYPE` int  COMMENT "None" ,
`PURCHASE_FORMULA_TYPE` int  COMMENT "购买力公式类型:0-无限制;1-现金购买力(目前只在沙股及IM比例为100%情况下有这一设定)" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_agt_settle_margin_ratio_di' 