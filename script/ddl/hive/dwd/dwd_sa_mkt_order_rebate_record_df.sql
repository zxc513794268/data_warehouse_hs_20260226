create external table  sahm_dwd.dwd_sa_mkt_order_rebate_record_df ( 
`id` bigint COMMENT "记录id" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`rebate_contract_id` bigint COMMENT "用户返还合约id" ,
`member_id` bigint COMMENT "用户id" ,
`member_coupon_id` bigint COMMENT "用户卡券id" ,
`fund_account` string COMMENT "用户资金号" ,
`market_type` int COMMENT "市场类型 [1:沙股 2:美股]" ,
`security_type` int COMMENT "交易品种" ,
`trade_order_id` bigint COMMENT "交易订单ID" ,
`trade_amount` decimal(32,9) COMMENT "交易成交金额" ,
`trade_commission` decimal(32,9) COMMENT "交易佣金金额" ,
`trade_date` string COMMENT "订单成交时间" ,
`calc_result_type` int COMMENT "计算结果类型[0:可返佣 1:不可返佣-单笔交易上限 2:不可返佣-总金额上限 3:不可返佣-合约终止 9：不可返佣-其他原因]" ,
`currency` string COMMENT "返佣币种类型[SAR:沙特里亚尔, USD:美元]" ,
`rebate_amount` decimal(32,9) COMMENT "应返还金额" ,
`rebate_actual_amount` decimal(32,9) COMMENT "实际返还金额" ,
`status` int COMMENT "返佣状态 [0:初始化 1:计算中 2:已计算 3：加钱中 4:返佣成功 5:返佣失败]" ,
`error_message` string COMMENT "错误信息" ,
`finish_time` string COMMENT "返还完成时间" ,
`remark` string COMMENT "备注" ,
`features` string COMMENT "扩展信息" ,
`version` bigint COMMENT "乐观锁版本" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" ,
`rebate_type` int COMMENT "返还类型 [0: 交易返佣 1: 交易返现]" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '订单返还记录表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_order_rebate_record_df' 