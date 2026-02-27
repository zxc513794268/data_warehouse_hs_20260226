create external table  sahm_ods.ods_ksa_orionbroker_adviser_bonus_df ( 
`id` int COMMENT "ID" ,
`adviser_bonus_code` string COMMENT "套餐编码" ,
`adviser_bonus_name` string COMMENT "套餐名称" ,
`status` int COMMENT "状态" ,
`period_flag` int COMMENT "是否分段" ,
`market` int COMMENT "市场" ,
`data_jsons` string COMMENT "返佣基础值和提成比例" ,
`notes` string COMMENT "备注" ,
`flag_bit` int COMMENT "位移标记" ,
`features` string COMMENT "扩展son数据结构" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "修改时间" ,
`cal_object_type` int COMMENT "计算对象" ,
`max_rebate` string COMMENT "最高费用" ,
`min_rebate` string COMMENT "最低费用" )
comment '返佣套餐表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_orionbroker_adviser_bonus_df' 