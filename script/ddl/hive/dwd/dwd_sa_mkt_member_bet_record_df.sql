create external table  sahm_dwd.dwd_sa_mkt_member_bet_record_df ( 
`id` bigint COMMENT "id" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`round_id` int COMMENT "竞猜场次Id" ,
`member_id` bigint COMMENT "用户id" ,
`activity_id` bigint COMMENT "活动ID" ,
`market_type` string COMMENT "市场类型[沙股:S,美股:P]" ,
`data_type` string COMMENT "dataType[沙股指数:60001,美股指数:20001]" ,
`stock_code` string COMMENT "股票代码" ,
`guess_option` int COMMENT "竞猜值[涨:1,跌:2]" ,
`bet_time` string COMMENT "竞猜提交时间" ,
`bet_result` int COMMENT "竞猜结果状态[0:未知,1:猜中,2:未猜中]" ,
`status` int COMMENT "竞猜状态[0:已删除, 1:已提交,2:已结算]" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建者" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新者" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户竞猜记录'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_member_bet_record_df' 