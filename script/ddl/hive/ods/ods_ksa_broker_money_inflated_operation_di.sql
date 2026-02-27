create external table  sahm_ods.ods_ksa_broker_money_inflated_operation_di ( 
`ID` string  COMMENT "主键id" ,
`ACCOUNT_OWNER_ID` string  COMMENT "客户号" ,
`BASE_MONEY_ACCOUNT_ID` string  COMMENT "资金号" ,
`MONEY_TYPE` string  COMMENT "币种" ,
`AMOUNT` string  COMMENT "虚增数量" ,
`MARKET` string  COMMENT "市场" ,
`BALANCE_LOG_DATE` string  COMMENT "虚增创建的营业日" ,
`EFFECTIVE_DATE` string  COMMENT "生效日期" ,
`TRADE_DATE` string  COMMENT "冻结创建的交易日" ,
`BACK_DATE` string  COMMENT "自动虚减日期" ,
`USER_ID` string  COMMENT "用户ID" ,
`USER_NAME` string  COMMENT "用户名" ,
`LOGIN_ID` string  COMMENT "登录ID" ,
`NEED_ADD` string  COMMENT "虚增类型 1-普通虚减 2-虚减转加钱" ,
`OUR_ACCOUNT_SHORT_CODE` string  COMMENT "公司银行账户简码" ,
`OUR_ACCOUNT_CODE_FROM_BANK` string  COMMENT "公司银行账户" ,
`REMARK` string  COMMENT "备注" ,
`TRANSFER_BIZ_TYPE` string  COMMENT "创建虚增时使用的流水类型" ,
`BIZ_DESC` string  COMMENT "业务描述" ,
`BIZ_CODE` string  COMMENT "业务代码" ,
`OTHER_TRANSFER_BIZ_TYPE` string  COMMENT "其他业务类型" ,
`OTHER_BIZ_DESC` string  COMMENT "其他业务描述" ,
`OTHER_BIZ_CODE` string  COMMENT "其他业务代码" ,
`FLAG_BIT` string  COMMENT "标志位" ,
`FEATURES` string  COMMENT "特征" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间（UTC）" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间（UTC）" ,
`STATUS` string  COMMENT "状态 1-冻结 2-已虚减 -99-删除" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_broker_money_inflated_operation_di' 