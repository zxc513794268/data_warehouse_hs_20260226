create external table  sahm_ods.ods_ksa_broker_account_owner_communication_di ( 
`ID` string  COMMENT "主键id" ,
`ACCOUNT_OWNER_ID` string  COMMENT "客户ID" ,
`ADDRESS_NO` string  COMMENT "地址编号" ,
`RECIPIENT` string  COMMENT "收件人" ,
`RECIPIENT_CHINESE_NAME` string  COMMENT "收件人中文名" ,
`CONTACT_ADDRESS` string  COMMENT "合约地址" ,
`CONTACT_CHINESE_ADDRESS` string  COMMENT "合约中文地址" ,
`MOBILE_PHONE` string  COMMENT "手机号" ,
`CITY_CODE` string  COMMENT "城市编码" ,
`CONTACT_PHONE` string  COMMENT "联系电话" ,
`HOME_PHONE` string  COMMENT "家庭电话" ,
`OFFICE_PHONE` string  COMMENT "办公室电话" ,
`FIX` string  COMMENT "fix联系方式" ,
`EMAIL` string  COMMENT "邮箱" ,
`WECHAT` string  COMMENT "wechat联系方式" ,
`INTERNAL_REMARK` string  COMMENT "备注" ,
`VERIFY_MD5` string  COMMENT "MD5校验值" ,
`FLAG_BIT` string  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" ,
`STATUS` string  COMMENT "状态" ,
`PHONE_AREA_CODE` string  COMMENT "手机号码区号" ,
`ENCRYPTED` string  COMMENT "加密标识 0 未加密 非1 加密的版本号" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_broker_account_owner_communication_di' 