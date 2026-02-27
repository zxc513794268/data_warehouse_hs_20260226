create external table  sahm_dwd.dwd_sa_ast_holding_cost_log_di ( 
`id` int COMMENT "主键Id" ,
`FUND_ACCOUNT` string  COMMENT "资金号",
`EXCHANGE_TYPE` string  COMMENT "市场",
`from_source_id` bigint COMMENT "源id" ,
`from_source_sub_id` bigint COMMENT "源subid" ,
`from_source_type` int COMMENT "源类型" ,
`asset_account_id` bigint COMMENT "证券号" ,
`stock_code` string COMMENT "证券代码" ,
`transfer_biz_type` int COMMENT "业务类型" ,
`operate_type` int COMMENT "变动类型(区分交易/非交易/调整)" ,
`add_share` decimal(32,9) COMMENT "本次操作数量,区分正负" ,
`price` decimal(32,9) COMMENT "本次操作单价" ,
`fee` decimal(32,9) COMMENT "本次操作费用" ,
`bfo_current_share` decimal(32,9) COMMENT "操作前持仓数量" ,
`bfo_avg_cost_price` decimal(32,9) COMMENT "操作前移动平均成本价" ,
`bfo_avg_cost_price_with_fee` decimal(32,9) COMMENT "操作前移动平均成本价含费" ,
`end_current_share` decimal(32,9) COMMENT "操作后持仓数量" ,
`end_avg_cost_price` decimal(32,9) COMMENT "操作后移动平均成本价" ,
`end_avg_cost_price_with_fee` decimal(32,9) COMMENT "操作后移动平均成本价含费" ,
`occur_time` string COMMENT "发生时间" ,
`order_id` string COMMENT "排序id" ,
`status` int COMMENT "状态" ,
`features` string COMMENT "扩展json数据结构" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "修改时间" ,
`create_by` string COMMENT "创建" ,
`update_by` string COMMENT "修改" ,
`contract_size` int COMMENT "合约乘数" ,
`market` int COMMENT "市场" ,
`balance_log_date` int COMMENT "营业日" ,
`trade_date` int COMMENT "交易日" ,
`fix_amount` decimal(32,9) COMMENT "调整金额" ,
`entrust_full_qty` decimal(32,9) COMMENT "委托全成数量" ,
`last_send_time` string COMMENT "最新发送时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '持仓平均成本价流水表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_ast_holding_cost_log_di' 