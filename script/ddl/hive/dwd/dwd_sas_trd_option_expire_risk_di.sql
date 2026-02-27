create external table  sahm_dwd.dwd_sas_trd_option_expire_risk_di ( 
`ID` bigint  COMMENT "主键" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`CURRENCY` string  COMMENT "币种",
`CURRENT_RISK_STATUS` int  COMMENT "当前风险状态" ,
`CURRENT_RISK_RATIO` decimal(32,9)  COMMENT "当前风险比例" ,
`CURRENT_MARGIN_CALL` decimal(32,9)  COMMENT "当前活期保证金" ,
`CURRENT_DEBT_AMOUNT` decimal(32,9)  COMMENT "当前债务金额" ,
`CURRENT_NAV` decimal(32,9)  COMMENT "当前NAV" ,
`CURRENT_IM` decimal(32,9)  COMMENT "当前IM" ,
`CURRENT_MM` decimal(32,9)  COMMENT "当前MM" ,
`AFTER_RISK_STATUS` int  COMMENT "预期风险状态" ,
`AFTER_RISK_RATIO` decimal(32,9)  COMMENT "预期风险比例" ,
`AFTER_MARGIN_CALL` decimal(32,9)  COMMENT "预期活期保证金" ,
`AFTER_DEBT_AMOUNT` decimal(32,9)  COMMENT "预期债务金额" ,
`AFTER_NAV` decimal(32,9)  COMMENT "预期NAV" ,
`AFTER_IM` decimal(32,9)  COMMENT "预期IM" ,
`AFTER_MM` decimal(32,9)  COMMENT "预期MM" ,
`STATUS` int  COMMENT "状态" ,
`FEATURES` string  COMMENT "附加字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" ,
`BASE_MONEY_ACCOUNT_ID` bigint  COMMENT "资金号(钱包id)" ,
`ACCOUNT_OWNER_ID` bigint  COMMENT "客户ID" ,
`ASSET_ACCOUNT_ID` bigint  COMMENT "资产ID" ,
`TRADE_DATE` string  COMMENT "交易日" ,
`BALANCE_LOG_DATE` string  COMMENT "营业日" ,
`MONEY_TYPE` int  COMMENT "币种" ,
`TRIGGER_TYPE` int  COMMENT "触发类型" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_trd_option_expire_risk_di' 