create external table  sahm_ods.ods_ksa_broker_money_balance_operation_di ( 
`ID` string  COMMENT "主键id" ,
`ACCOUNT_OWNER_ID` string  COMMENT "客户ID" ,
`BASE_MONEY_ACCOUNT_ID` string  COMMENT "资金号" ,
`MONEY_TYPE` string  COMMENT "币种类型" ,
`MARKET` string  COMMENT "市场" ,
`MONEY_HOLDING_AMOUNT` string  COMMENT "已交收" ,
`SETTLE_T1_AMOUNT` string  COMMENT "T+1待交收金额" ,
`SETTLE_T2_AMOUNT` string  COMMENT "T+2待交收金额" ,
`OPERATION_TYPE` string  COMMENT "操作类型" ,
`REMARK` string  COMMENT "备注" ,
`ASSET_CHECK_TYPE` string  COMMENT "冲正原因" ,
`TRADE_DATE` string  COMMENT "交易日期" ,
`EFFECTIVE_DATE` string  COMMENT "生效日期" ,
`BALANCE_LOG_DATE` string  COMMENT "营业日" ,
`OUR_ACCOUNT_SHORT_CODE` string  COMMENT "公司银行记录代码" ,
`OUR_ACCOUNT_CODE_FROM_BANK` string  COMMENT "公司银行-银行卡号 银行账号" ,
`TRANSFER_BIZ_TYPE` string  COMMENT "业务类型" ,
`OTHER_BIZ_CODE` string  COMMENT "其他业务编码" ,
`BIZ_DESC` string  COMMENT "业务描述" ,
`FROM_SOURCE_ID` string  COMMENT "来源id" ,
`FROM_SOURCE_TYPE` string  COMMENT "来源类型" ,
`FROM_SOURCE_SUB_ID` string  COMMENT "来源子id" ,
`USER_ID` string  COMMENT "用户ID" ,
`USER_NAME` string  COMMENT "用户名" ,
`LOGIN_ID` string  COMMENT "登录ID" ,
`USER_IP1` string  COMMENT "用户IP地址1" ,
`USER_IP2` string  COMMENT "用户IP地址2" ,
`USER_MACHINE_ID` string  COMMENT "用户机器ID" ,
`USER_MACHINE_TRACE_ID` string  COMMENT "用户机器追踪ID" ,
`USER_MAC_ADDR` string  COMMENT "用户MAC地址" ,
`STATUS` string  COMMENT "状态" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间（UTC）" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间（UTC）" ,
`VERIFY_MD5` string  COMMENT "MD5验证码" ,
`FLAG_BIT` string  COMMENT "标志位" ,
`FEATURES` string  COMMENT "特征" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_broker_money_balance_operation_di' 