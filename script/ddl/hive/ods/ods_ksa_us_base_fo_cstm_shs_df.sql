create external table  sahm_ods.ods_ksa_us_base_fo_cstm_shs_df ( 
`symbol_nasdaq` string COMMENT "" ,
`symbol_cqs` string COMMENT "" ,
`symbol_region` string COMMENT "" ,
`free_shares_company_in` double COMMENT "" ,
`create_time` string COMMENT "" ,
`update_time` string COMMENT "" ,
`xdbmask` bigint COMMENT "" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_us_base_fo_cstm_shs_df' 