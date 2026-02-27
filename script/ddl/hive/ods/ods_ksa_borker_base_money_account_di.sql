create external table  sahm_ods.ods_ksa_borker_base_money_account_di ( 
`ID` string  COMMENT "数据ID" ,
`ACCOUNT_OWNER_ID` string  COMMENT "客户ID" ,
`PRIORITY_LEVEL` string  COMMENT "主副标记" ,
`VERIFY_MD5` string  COMMENT "签名串" ,
`FLAG_BIT` string  COMMENT "位移标记" ,
`FEATURES` string  COMMENT "扩展json数据结构" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" ,
`MONEY_ACCOUNT_TYPE` string  COMMENT "账户属性" ,
`MONEY_ACCOUNT_NAME` string  COMMENT "账号名称" ,
`MONEY_ACCOUNT_CATEGORY` string  COMMENT "账户类别" ,
`ACCOUNT_LIMIT_FLAG` string  COMMENT "账户限制" ,
`MONEY_ACCOUNT_STATUS` string  COMMENT "账户状态" ,
`ACCOUNT_ASSET_LEVEL` string  COMMENT "资产级别" ,
`OPEN_DATE` string  COMMENT "开户资金号日期" ,
`CLOSE_DATE` string  COMMENT "注销资金号日期" ,
`REMARKS` string  COMMENT "备注" ,
`ACCOUNT_MARKED_FLAG` string  COMMENT "客户标识" ,
`NEW_BASE_MONEY_ID` string  COMMENT "升降级后新的资金号ID" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_borker_base_money_account_di' 