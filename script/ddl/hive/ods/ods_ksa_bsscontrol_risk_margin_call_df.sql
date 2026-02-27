create external table  sahm_ods.ods_ksa_bsscontrol_risk_margin_call_df ( 
`id` int COMMENT "阀值ID" ,
`valve_value` string COMMENT "" ,
`valve_desc` string COMMENT "描述" ,
`oper_name` string COMMENT "操作员名称" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "修改时间" ,
`flag_bit` bigint COMMENT "次要状态合并字段" ,
`features` string COMMENT "次要状态合并字段" )
comment '风控阀值配置表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_bsscontrol_risk_margin_call_df' 