create external table  sahm_dwd.dwd_sas_agt_auto_trade_task_relation_di ( 
`id` bigint COMMENT "主键ID" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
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
`update_time` string COMMENT "修改时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '自动交易任务关联表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_auto_trade_task_relation_di' 