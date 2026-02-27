create external table  sahm_ods.ods_ksa_marketing_link_marketing_link_df ( 
`id` bigint COMMENT "表ID" ,
`link_type` int COMMENT "类别[0:DEFAULT 1:CPS 2:ACTIVITY等]" ,
`encoded` string COMMENT "短链接编码" ,
`raw_link` string COMMENT "原始URL" ,
`domain_name` string COMMENT "短链域名" ,
`pv` bigint COMMENT "pv" ,
`remark` string COMMENT "备注" ,
`status` int COMMENT "状态[0:无效 1:有效]" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建时间" ,
`updated_by` string COMMENT "修改人" ,
`updated_date` string COMMENT "修改时间" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_marketing_link_marketing_link_df' 