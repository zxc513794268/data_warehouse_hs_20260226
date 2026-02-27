create external table  sahm_ods.ods_ksa_broker_asset_account_transfer_log_di ( 
`ID` string  COMMENT "主键id" ,
`ACCOUNT_OWNER_ID` string  COMMENT "客户ID" ,
`ASSET_ACCOUNT_ID` string  COMMENT "资产账号id" ,
`TRANSFER_TYPE` string  COMMENT "账号升降级类型" ,
`NEW_ASSET_ACCOUNT_ID` string  COMMENT "新的资产账号" ,
`OPERATOR_ID` string  COMMENT "操作员id" ,
`TRADE_PLATFORM` string  COMMENT "交易平台" ,
`FROM_SOURCE_ID` string  COMMENT "来源id" ,
`FROM_SOURCE_TYPE` string  COMMENT "来源类型" ,
`STATUS` string  COMMENT "状态" ,
`VERIFY_MD5` string  COMMENT "MD5校验值" ,
`FLAG_BIT` string  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间" ,
`TRANSFER_BIZ_TYPE` string  COMMENT "业务类型" ,
`TRADE_DATE` string  COMMENT "交易日期" ,
`PURCHASE_POWER_TYPE` string  COMMENT "购买力类型" ,
`MARKET` string  COMMENT "市场" ,
`OPERATOR_NAME` string  COMMENT "操作员名称" ,
`LOGIN_ID` string  COMMENT "登录id" ,
`OPERATOR_IP1` string  COMMENT "合规字段 ip" ,
`OPERATOR_IP2` string  COMMENT "合规字段 ip" ,
`OPERATOR_MACHINE_ID` string  COMMENT "合规字段 机器id" ,
`OPERATOR_MACHINE_TRACE_ID` string  COMMENT "合规字段 机器traceId" ,
`OPERATOR_MAC_ADDR` string  COMMENT "合规字段 网卡地址" ,
`BASE_MONEY_ACCOUNT_ID` string  COMMENT "资金号" ,
`NEW_BASE_MONEY_ACCOUNT_ID` string  COMMENT "新资金号" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_broker_asset_account_transfer_log_di' 