create external table  sahm_ods.ods_ksa_bss_auto_trade_task_relation_df ( 
`id` bigint COMMENT "主键ID" ,
`task_id` bigint COMMENT "任务ID" ,
`contract_no` bigint COMMENT "合约号" ,
`order_id` bigint COMMENT "订单ID" ,
`side` int COMMENT "方向：1-买，2-卖" ,
`auto` int COMMENT "是否自动：1-是，0-否" ,
`account_owner_id` bigint COMMENT "murabaha客户号" ,
`asset_account_id` bigint COMMENT "murabaha资产号" ,
`is_deleted` int COMMENT "删除标识：1-是，0-否" ,
`features` string COMMENT "扩展JSON数据结构" ,
`create_by` string COMMENT "创建人" ,
`update_by` string COMMENT "修改人" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "修改时间" )
comment '自动交易任务关联表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_bss_auto_trade_task_relation_df' 