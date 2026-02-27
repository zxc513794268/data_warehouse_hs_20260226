create external table  sahm_dwd.dwd_sas_var_us_option_info_di ( 
`ID` bigint  COMMENT "主键id" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`CURRENCY` string  COMMENT "币种",
`OPTION_NAME` string  COMMENT "期权名称" ,
`OPTION_SYMBOL` string  COMMENT "期权代码" ,
`OPTION_TYPE` int  COMMENT "期权类型" ,
`MONEY_TYPE` int  COMMENT "币种" ,
`UNDERLYING_SECURITY` string  COMMENT "对标证券" ,
`STRIKE_PRICE` decimal(32,9)  COMMENT "行权价格" ,
`CONTRACT_SIZE` bigint  COMMENT "合约容量" ,
`PRODUCT_TYPE` int  COMMENT "产品类型" ,
`SETTLEMENT_TYPE` int  COMMENT "结算类型" ,
`EXERCISE_TYPE` int  COMMENT "行权方式" ,
`STATUS` int  COMMENT "状态" ,
`BUY_SELL_FLAG` int  COMMENT "买卖控制" ,
`ISIN` string  COMMENT "isin唯一证券标识" ,
`VERIFY_MD5` string  COMMENT "有效签名串" ,
`DELETE_FLAG` int  COMMENT "是否删除: 0 正常，1:已删除" ,
`VERSION` bigint  COMMENT "版本号" ,
`FLAG_BIT` bigint  COMMENT "扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" ,
`MARKET` int  COMMENT "市场" ,
`PLATE_TYPE` int  COMMENT "板块" ,
`LAST_PREMIUM` decimal(32,9)  COMMENT "权利金昨收价" ,
`TIME_VALUE` decimal(32,9)  COMMENT "时间价值" ,
`TRADE_QTY` bigint  COMMENT "交易量" ,
`SUSPEND_DAYS` bigint  COMMENT "停牌天数" ,
`TAX_FLAG` int  COMMENT "印花税标识" ,
`PRICE_STEP` decimal(32,9)  COMMENT "价差" ,
`EXPIRATION_DATE` bigint  COMMENT "到期日" ,
`LAST_TRADING_DATE` bigint  COMMENT "最近交易日" ,
`SUSPEND_DATE` bigint  COMMENT "暂停日期" ,
`DELIVERY_SECURITY_ID` bigint  COMMENT "交割股票ID" ,
`DELIVERY_SECURITY_CODE` string  COMMENT "交割股票ID" ,
`DELIVERY_QUANTITY` decimal(32,9)  COMMENT "交割数量" ,
`DELIVERY_AMOUNT` decimal(32,9)  COMMENT "交割金额" ,
`DUE_DAYS` int  COMMENT "到期天数，-99=初始化，0=到期，0 <
剩余到期时间" ,
`EXPIRATION_TYPE` int  COMMENT "到期周期类型 UsOptionExpirationTypeEnum" ,
`SETTLEMENT_TICKER` string  COMMENT "结算指数标的" ,
`SETTLEMENT_DATE_TYPE` int  COMMENT "结算周期类型, 1-AM，2-PM" ,
`TICK_SIZE` string  COMMENT "行情同步的价差" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_var_us_option_info_di' 