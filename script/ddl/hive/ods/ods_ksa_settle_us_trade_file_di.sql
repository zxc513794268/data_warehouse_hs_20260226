create external table  sahm_ods.ods_ksa_settle_us_trade_file_di ( 
`ID` string  COMMENT "主键" ,
`BATCH` string  COMMENT "批次" ,
`ACCOUNT_TYPE` string  COMMENT "账户类型" ,
`CLIENT_ACCOUNT_ID` string  COMMENT "华盛id，类似席位号" ,
`MONEY_TYPE` string  COMMENT "货币" ,
`SECURITY_CODE` string  COMMENT "股票代码" ,
`SECURITY_NAME` string  COMMENT "股票名称" ,
`TRADE_PRICE` string  COMMENT "股票价格" ,
`TRADE_MONEY` string  COMMENT "股票金额" ,
`BS_INDICATOR` string  COMMENT "买卖方向" ,
`TRADE_DATE` string  COMMENT "交易日期" ,
`TRADE_TIME` string  COMMENT "交易时间" ,
`EXEC_ID` string  COMMENT "关联Id" ,
`FEATURES` string  COMMENT "扩展json数据结构 " ,
`FLAG_BIT` string  COMMENT "扩展" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" ,
`SECURITY_ID` string  COMMENT "证券ID " ,
`TRADE_TYPE` string  COMMENT "交易类型 " ,
`QUANTITY` string  COMMENT "数量 " ,
`TRADE_PLATFORM` string  COMMENT "交易平台" ,
`REPORT_NO` string  COMMENT "申报编号" ,
`FROM_SOURCE_TYPE` string  COMMENT "数据来源类型" ,
`STATUS` string  COMMENT "删除等状态标志" ,
`FROM_SOURCE_ID` string  COMMENT "数据来源ID" ,
`ASSET_CLASS` string  COMMENT "证券类型" ,
`NOTES_CODES` string  COMMENT "业务代码" ,
`PUT_CALL` string  COMMENT "期权类型" ,
`MATCH_STATUS` string  COMMENT "匹配状态" ,
`IB_COMMISSION` string  COMMENT "美股市场特殊客户IB收费" ,
`EXCHANGE` string  COMMENT "上手文件中交易所类型，如：NASDAQ" ,
`OPEN_CLOSE` string  COMMENT "开仓平仓" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_settle_us_trade_file_di' 