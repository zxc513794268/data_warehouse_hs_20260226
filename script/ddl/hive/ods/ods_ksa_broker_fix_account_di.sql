create external table  sahm_ods.ods_ksa_broker_fix_account_di ( 
`ID` string  COMMENT "主键id" ,
`MARKET` string  COMMENT "市场" ,
`ACCOUNT_NUMBER` string  COMMENT "账号编码" ,
`ACCOUNT_NAME` string  COMMENT "账号名称" ,
`USER_NAME` string  COMMENT "用户名称" ,
`NATIONALITY` string  COMMENT "国籍" ,
`SIDE` string  COMMENT "交易方向" ,
`OPTION_CALL_SIDE` string  COMMENT "CALL期权交易方向" ,
`OPTION_PUT_SIDE` string  COMMENT "PUT期权交易方向" ,
`CUSTODIAN_ID` string  COMMENT "托管商id" ,
`CUSTODIAN_NAME` string  COMMENT "托管商名称" ,
`BRANCH_ID` string  COMMENT "子仓id" ,
`BRANCH_NAME` string  COMMENT "子仓名称" ,
`STATUS` string  COMMENT "状态" ,
`FLAG_BIT` string  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间" ,
`VERIFY_MD5` string  COMMENT "MD5校验值" ,
`ACCOUNT_CATEGORY` string  COMMENT "账户类型" ,
`WHT_RATE` string  COMMENT "预扣税优惠税率 0 0.1 0.3" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_broker_fix_account_di' 