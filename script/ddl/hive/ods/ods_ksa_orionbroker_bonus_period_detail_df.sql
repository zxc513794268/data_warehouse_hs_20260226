create external table  sahm_ods.ods_ksa_orionbroker_bonus_period_detail_df ( 
`id` int COMMENT "ID" ,
`adviser_bonus_id` int COMMENT "套餐id" ,
`bonus_entrust_way_id` int COMMENT "下单配置id" ,
`benchmark_type` int COMMENT "基准类型" ,
`benchmark_amount` string COMMENT "基准值" ,
`commission_pencent` string COMMENT "计算比例" ,
`max_rebate` string COMMENT "最高费用" ,
`min_rebate` string COMMENT "最低费用" ,
`status` int COMMENT "状态" ,
`flag_bit` int COMMENT "位移标记" ,
`features` string COMMENT "扩展son数据结构" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "修改时间" )
comment '返佣套餐分段配置表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_orionbroker_bonus_period_detail_df' 