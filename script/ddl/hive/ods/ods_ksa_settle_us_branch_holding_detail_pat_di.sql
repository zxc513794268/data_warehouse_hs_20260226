create external table  sahm_ods.ods_ksa_settle_us_branch_holding_detail_pat_di ( 
`ID` string  COMMENT "主键id" ,
`TRADE_DATE` string  COMMENT "交易日" ,
`FROM_SOURCE_ID` string  COMMENT "幂等字段" ,
`ACCOUNT_OWNER_ID` string  COMMENT "客户号" ,
`ASSET_ACCOUNT_ID` string  COMMENT "证券号" ,
`MARKET` string  COMMENT "市场" ,
`SECURITY_ID` string  COMMENT "证券id" ,
`SECURITY_CODE` string  COMMENT "证券代码" ,
`SECURITY_NAME` string  COMMENT "证券名称" ,
`CUSTODIAN_ID` string  COMMENT "托管商id" ,
`CUSTODIAN_NAME` string  COMMENT "托管商名字" ,
`BRANCH_ID` string  COMMENT "子仓id" ,
`BRANCH_NAME` string  COMMENT "子仓名称" ,
`REGISTER_TYPE` string  COMMENT "证券登记类型" ,
`SETTLE_QUANTITY` string  COMMENT "已交收数量" ,
`SETTLE_T1_QUANTITY` string  COMMENT "T1待交收" ,
`SETTLE_T2_QUANTITY` string  COMMENT "T2待交收" ,
`SETTLE_TN_QUANTITY` string  COMMENT "TN待交收" ,
`SETTLE_OVERDUE_QUANTITY` string  COMMENT "逾期待交收" ,
`VERIFY_MD5` string  COMMENT "校验MD5" ,
`FLAG_BIT` string  COMMENT "标志位" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间" ,
`MONEY_TYPE` string  COMMENT "币种" ,
`BALANCE_LOG_DATE` string  COMMENT "营业日" ,
`SECURITY_TYPE` string  COMMENT "证券类型" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_settle_us_branch_holding_detail_pat_di' 