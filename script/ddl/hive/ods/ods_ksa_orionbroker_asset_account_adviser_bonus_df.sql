create external table  sahm_ods.ods_ksa_orionbroker_asset_account_adviser_bonus_df ( 
`id` int COMMENT "ID" ,
`asset_account_id` bigint COMMENT "" ,
`adviser_bonus_id` int COMMENT "返佣套餐id" ,
`status` int COMMENT "状态" ,
`flag_bit` int COMMENT "位移标记" ,
`features` string COMMENT "扩展son数据结构" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "修改时间" )
comment '资产账号返佣套餐关系表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_orionbroker_asset_account_adviser_bonus_df' 