create external table  sahm_ods.ods_ksa_settle_option_expire_risk_di ( 
`ID` string  COMMENT "主键" ,
`CURRENT_RISK_STATUS` string  COMMENT "当前风险状态" ,
`CURRENT_RISK_RATIO` string  COMMENT "当前风险比例" ,
`CURRENT_MARGIN_CALL` string  COMMENT "当前活期保证金" ,
`CURRENT_DEBT_AMOUNT` string  COMMENT "当前债务金额" ,
`CURRENT_NAV` string  COMMENT "当前NAV" ,
`CURRENT_IM` string  COMMENT "当前IM" ,
`CURRENT_MM` string  COMMENT "当前MM" ,
`AFTER_RISK_STATUS` string  COMMENT "预期风险状态" ,
`AFTER_RISK_RATIO` string  COMMENT "预期风险比例" ,
`AFTER_MARGIN_CALL` string  COMMENT "预期活期保证金" ,
`AFTER_DEBT_AMOUNT` string  COMMENT "预期债务金额" ,
`AFTER_NAV` string  COMMENT "预期NAV" ,
`AFTER_IM` string  COMMENT "预期IM" ,
`AFTER_MM` string  COMMENT "预期MM" ,
`STATUS` string  COMMENT "状态" ,
`FEATURES` string  COMMENT "附加字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" ,
`BASE_MONEY_ACCOUNT_ID` string  COMMENT "资金号(钱包id)" ,
`ACCOUNT_OWNER_ID` string  COMMENT "客户ID" ,
`ASSET_ACCOUNT_ID` string  COMMENT "资产ID" ,
`TRADE_DATE` string  COMMENT "交易日" ,
`BALANCE_LOG_DATE` string  COMMENT "营业日" ,
`MONEY_TYPE` string  COMMENT "币种" ,
`TRIGGER_TYPE` string  COMMENT "触发类型" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_settle_option_expire_risk_di' 