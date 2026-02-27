create external table  sahm_ods.ods_ksa_orionbroker_bonus_entrust_way_df ( 
`id` int COMMENT "ID" ,
`adviser_bonus_id` int COMMENT "套餐id" ,
`entrust_way` int COMMENT "下单方式" ,
`rebate_benchmark_type` int COMMENT "基准" ,
`rebate_cal_type` int COMMENT "计算类型" ,
`status` int COMMENT "状态" ,
`flag_bit` int COMMENT "位移标记" ,
`features` string COMMENT "扩展son数据结构" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "修改时间" )
comment '套餐下单配置表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_orionbroker_bonus_entrust_way_df' 