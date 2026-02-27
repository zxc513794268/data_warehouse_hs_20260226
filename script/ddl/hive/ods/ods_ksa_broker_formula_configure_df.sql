create external table  sahm_ods.ods_ksa_broker_formula_configure_df ( 
`ID` string  COMMENT "主键id" ,
`CONFIGURE_TYPE` string  COMMENT "配置类型" ,
`MARKET` string  COMMENT "市场" ,
`ACCOUNT_CATEGORY` string  COMMENT "账户类型" ,
`ENTRUST_WAY` string  COMMENT "委托方式" ,
`OPTION_PRODUCT_TYPE` string  COMMENT "期权产品类型" ,
`CONTENT` string  COMMENT "内容" ,
`STATUS` string  COMMENT "状态" ,
`VERIFY_MD5` string  COMMENT "MD5校验值" ,
`FLAG_BIT` string  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_broker_formula_configure_df' 