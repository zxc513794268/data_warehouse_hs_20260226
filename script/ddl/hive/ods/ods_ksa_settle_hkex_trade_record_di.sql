create external table  sahm_ods.ods_ksa_settle_hkex_trade_record_di ( 
`ID` string  COMMENT "主键id" ,
`FROM_SOURCE_TYPE` string  COMMENT "来源类型" ,
`FROM_SOURCE_ID` string  COMMENT "来源id" ,
`TRADE_DATE` string  COMMENT "交易日期" ,
`TRADE_PLATFORM` string  COMMENT "交易平台" ,
`BATCH` string  COMMENT "批次" ,
`MARKET_TYPE` string  COMMENT "市场类型" ,
`RECORD_TYPE` string  COMMENT "记录类型" ,
`BROKER_NUMBER` string  COMMENT "机构编码" ,
`STOCK_CODE` string  COMMENT "证券代码" ,
`CURRENCY_CODE` string  COMMENT "货币编码" ,
`STOCK_SHORT_NAME` string  COMMENT "证券简称" ,
`BS_INDICATOR` string  COMMENT "买卖指示器" ,
`TRANSACTION_TIME` string  COMMENT "交易时间HH:MM:SS" ,
`QUANTITY` string  COMMENT "数量" ,
`PRICE` string  COMMENT "价格" ,
`CORRESPONDING_BROKER_NUMBER` string  COMMENT "对应的broker号" ,
`CCASS_STOCK_INDICATOR` string  COMMENT "ccass Stock Indicator" ,
`TRADE_CLASSIFICATION` string  COMMENT "交易分类" ,
`TRADE_TYPE` string  COMMENT "交易类型" ,
`DIRECT_INDICATOR` string  COMMENT "方向" ,
`SETTLEMENT_TYPE` string  COMMENT "结算类型" ,
`BROKER_REFERENCE` string  COMMENT "BROKER REFERENCE" ,
`TRADE_REFERENCE_NUMBER` string  COMMENT "数量" ,
`CLIENT_ACCOUNT` string  COMMENT "客户端账户" ,
`MARKET_CODE` string  COMMENT "市场代码" ,
`BS_USER_ID` string  COMMENT "bss用户id" ,
`STATUS` string  COMMENT "状态" ,
`FEATURES` string  COMMENT "扩展字段" ,
`FLAG_BIT` string  COMMENT "bit位扩展字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" ,
`VERIFY_MD5` string  COMMENT "MD5校验值" ,
`MATCH_STATUS` string  COMMENT "匹配状态" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_settle_hkex_trade_record_di' 