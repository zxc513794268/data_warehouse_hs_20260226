create external table  sahm_ods.ods_ksa_broker_custodian_info_df ( 
`ID` string  COMMENT "主键id" ,
`NAME` string  COMMENT "名称" ,
`FULL_NAME` string  COMMENT "全名" ,
`CUSTODIAN_FLAG` string  COMMENT "是否为托管商 0不是 1是" ,
`BANK_FLAG` string  COMMENT "银行标志" ,
`PLEDGE_FLAG` string  COMMENT "pledge flag" ,
`CITY` string  COMMENT "城市" ,
`ADDRESS` string  COMMENT "地址" ,
`TEL` string  COMMENT "电话" ,
`FAX` string  COMMENT "fax联系方式" ,
`FAX_TEL` string  COMMENT "fax tel联系方式" ,
`FAX_TEL_BACK` string  COMMENT "fax tel联系方式" ,
`EMAIL` string  COMMENT "邮箱" ,
`EXTERNAL_NUM` string  COMMENT "子仓外部编号" ,
`CONTENT` string  COMMENT "内容" ,
`CURRENCY` string  COMMENT "币种" ,
`REMARK` string  COMMENT "备注" ,
`STATUS` string  COMMENT "状态" ,
`VERIFY_MD5` string  COMMENT "MD5校验值" ,
`FLAG_BIT` string  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" ,
`CODE` string  COMMENT "编码" ,
`FACILITY` string  COMMENT "facility" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_broker_custodian_info_df' 