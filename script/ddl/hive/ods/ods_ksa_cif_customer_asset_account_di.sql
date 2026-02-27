create external table  sahm_ods.ods_ksa_cif_customer_asset_account_di ( 
`id` bigint COMMENT "pk" ,
`member_id` bigint COMMENT "用户id" ,
`bss_account` string COMMENT "bss客户号" ,
`fund_account` string COMMENT "资金号" ,
`asset_account` string COMMENT "证券账号/资产账号" ,
`market_flag` int COMMENT "市场" ,
`flag_bit` bigint COMMENT "flagBit[]" ,
`flag_bit_version` int COMMENT "flagBit版本" ,
`status` int COMMENT "状态[0-无效 1-正常]" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建日期" ,
`updated_by` string COMMENT "更新人" ,
`updated_date` string COMMENT "更新日期" ,
`third_account` string COMMENT "第三方证券账户id" )
comment '用户证券账号表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_cif_customer_asset_account_di' 