create external table  sahm_dwd.dwd_sas_ast_us_option_exercise_record_di ( 
`ID` bigint  COMMENT "主键id" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`CURRENCY` string  COMMENT "币种",
`TRADE_DATE` string  COMMENT "交易日" ,
`ASSET_OWNER_ID` bigint  COMMENT "客户号" ,
`ACCOUNT_ASSET_ID` bigint  COMMENT "证券号" ,
`STOCK_ID` bigint  COMMENT "证券id" ,
`STOCK_CODE` string  COMMENT "证券代码" ,
`STOCK_TYPE` bigint  COMMENT "证券类型" ,
`STOCK_NAME` string  COMMENT "证券名称" ,
`TRANSACTION_TYPE` int  COMMENT "行权/指派/过期" ,
`EXERCISE_SIDE` int  COMMENT "行权方向（买卖）" ,
`EXPIRY_DATE` int  COMMENT "到日期" ,
`OPTION_TYPE` int  COMMENT "期权类型" ,
`STRIKE_PRICE` decimal(32,9)  COMMENT "行权价" ,
`QUANTITY` decimal(32,9)  COMMENT "数量" ,
`TRADE_PRICE` decimal(32,9)  COMMENT "交易价格" ,
`MONEY_TYPE` int  COMMENT "币种" ,
`FROM_SOURCE_TYPE` int  COMMENT "幂等字段" ,
`FROM_SOURCE_ID` bigint  COMMENT "幂等字段" ,
`FROM_SOURCE_SUB_ID` bigint  COMMENT "幂等字段" ,
`CONTRACT_SIZE` int  COMMENT "合约容量" ,
`UNDERLYING` string  COMMENT "对标的证券\对应期权代码" ,
`MARKET` int  COMMENT "市场" ,
`TRADE_PLATFORM` int  COMMENT "交易平台" ,
`STATUS` int  COMMENT "状态" ,
`FLAG_BIT` bigint  COMMENT "标志位" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" ,
`ACTION_TIME` string  COMMENT "行权完成北京时间" ,
`WHT_RATE` decimal(32,9)  COMMENT "优惠税率" ,
`CLIENT_ACCOUNT_ID` string  COMMENT "客户账户号" ,
`EXERCISE_TYPE` int  COMMENT "行权类型" ,
`ACTUAL_DATE` int  COMMENT "IB 实际行权/指派/过期 交易日" ,
`DELIVERY_SECURITY_CODE` string  COMMENT "交割股票CODE" ,
`DELIVERY_QUANTITY` decimal(32,9)  COMMENT "交割股票数量" ,
`ACTUAL_STRIKE_PRICE` decimal(32,9)  COMMENT "实际行权价" ,
`PRODUCT_TYPE` int  COMMENT "期权产品类别" ,
`SETTLEMENT_DATE_TYPE` int  COMMENT "结算周期类型" ,
`DELIVERY_AMOUNT` decimal(32,9)  COMMENT "交割金额" ,
`DELIVERY_FEE` decimal(32,9)  COMMENT "交割费用" ,
`DELIVERY_FEE_VAT` decimal(32,9)  COMMENT "交割费用VAT" ,
`SETTLEMENT_TICKER` string  COMMENT "结算指数标的" ,
`SETTLEMENT_TICKER_PRICE` decimal(32,9)  COMMENT "结算指数标的结算价格" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_ast_us_option_exercise_record_di' 