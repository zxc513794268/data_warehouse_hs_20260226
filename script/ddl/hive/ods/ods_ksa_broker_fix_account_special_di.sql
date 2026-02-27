create external table  sahm_ods.ods_ksa_broker_fix_account_special_di ( 
`ID` string  COMMENT "主键" ,
`MARKET` string  COMMENT "市场" ,
`ACCOUNT_NUMBER` string  COMMENT "账号编码" ,
`ACCOUNT_NAME` string  COMMENT "账号名称" ,
`USER_NAME` string  COMMENT "用户名称" ,
`ACCOUNT_PROPERTIES` string  COMMENT "报盘账户属性（是否报到主站）" ,
`ACCOUNT_CATEGORY` string  COMMENT "账户类型" ,
`WHT_RATE` string  COMMENT "预扣税优惠税率" ,
`MAPPING_ACCOUNT` string  COMMENT "映射主站账号" ,
`ACCOUNT_OWNER_ID` string  COMMENT "客户号" ,
`BASE_MONEY_ACCOUNT_ID` string  COMMENT "资金号" ,
`ASSET_ACCOUNT_ID` string  COMMENT "证券号" ,
`SECURITY_TYPE` string  COMMENT "证券类型" ,
`SECURITY_CODE` string  COMMENT "证券编码" ,
`SIDE` string  COMMENT "交易方向" ,
`OPTION_CALL_SIDE` string  COMMENT "期权call方向" ,
`OPTION_PUT_SIDE` string  COMMENT "期权put方向" ,
`CUSTODIAN_ID` string  COMMENT "托管商id" ,
`BRANCH_ID` string  COMMENT "子仓id" ,
`STATUS` string  COMMENT "状态" ,
`FLAG_BIT` string  COMMENT "None" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_BY` string  COMMENT "创建人" ,
`UPDATE_BY` string  COMMENT "更新人" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间" ,
`VERIFY_MD5` string  COMMENT "验证md5" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_broker_fix_account_special_di' 