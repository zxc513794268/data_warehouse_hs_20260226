create external table  sahm_ods.ods_ksa_broker_us_option_info_di ( 
`ID` string  COMMENT "主键id" ,
`OPTION_NAME` string  COMMENT "期权名称" ,
`OPTION_SYMBOL` string  COMMENT "期权代码" ,
`OPTION_TYPE` string  COMMENT "期权类型" ,
`MONEY_TYPE` string  COMMENT "币种" ,
`UNDERLYING_SECURITY` string  COMMENT "对标证券" ,
`STRIKE_PRICE` string  COMMENT "行权价格" ,
`CONTRACT_SIZE` string  COMMENT "合约容量" ,
`PRODUCT_TYPE` string  COMMENT "产品类型" ,
`SETTLEMENT_TYPE` string  COMMENT "结算类型" ,
`EXERCISE_TYPE` string  COMMENT "行权方式" ,
`STATUS` string  COMMENT "状态" ,
`BUY_SELL_FLAG` string  COMMENT "买卖控制" ,
`ISIN` string  COMMENT "isin唯一证券标识" ,
`VERIFY_MD5` string  COMMENT "有效签名串" ,
`DELETE_FLAG` string  COMMENT "是否删除: 0 正常，1:已删除" ,
`VERSION` string  COMMENT "版本号" ,
`FLAG_BIT` string  COMMENT "扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" ,
`MARKET` string  COMMENT "市场" ,
`PLATE_TYPE` string  COMMENT "板块" ,
`LAST_PREMIUM` string  COMMENT "权利金昨收价" ,
`TIME_VALUE` string  COMMENT "时间价值" ,
`TRADE_QTY` string  COMMENT "交易量" ,
`SUSPEND_DAYS` string  COMMENT "停牌天数" ,
`TAX_FLAG` string  COMMENT "印花税标识" ,
`PRICE_STEP` string  COMMENT "价差" ,
`EXPIRATION_DATE` string  COMMENT "到期日" ,
`LAST_TRADING_DATE` string  COMMENT "最近交易日" ,
`SUSPEND_DATE` string  COMMENT "暂停日期" ,
`DELIVERY_SECURITY_ID` string  COMMENT "交割股票ID" ,
`DELIVERY_SECURITY_CODE` string  COMMENT "交割股票ID" ,
`DELIVERY_QUANTITY` string  COMMENT "交割数量" ,
`DELIVERY_AMOUNT` string  COMMENT "交割金额" ,
`DUE_DAYS` string  COMMENT "到期天数，-99=初始化，0=到期，0 <
剩余到期时间" ,
`EXPIRATION_TYPE` string  COMMENT "到期周期类型 UsOptionExpirationTypeEnum" ,
`SETTLEMENT_TICKER` string  COMMENT "结算指数标的" ,
`SETTLEMENT_DATE_TYPE` string  COMMENT "结算周期类型, 1-AM，2-PM" ,
`TICK_SIZE` string  COMMENT "行情同步的价差" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_broker_us_option_info_di' 