create external table  sahm_dwd.dwd_sa_agt_trade_cash_contract_df ( 
`id` bigint COMMENT "记录id" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`member_id` bigint COMMENT "用户id" ,
`member_coupon_id` bigint COMMENT "用户卡券id" ,
`market_type` int COMMENT "市场类型 [1:沙股 2:美股]" ,
`fund_account` string COMMENT "用户资金号" ,
`order_type` int COMMENT "订单类型[0:普通订单 1:条件单]" ,
`trade_order_id` bigint COMMENT "BSS交易订单ID" ,
`cond_order_id` bigint COMMENT "条件单ID" ,
`currency` string COMMENT "币种类型[SAR:沙特里亚尔, USD:美元] 默认跟随市场" ,
`max_cash_total` decimal(32,9) COMMENT "返现总金额上限" ,
`cash_amount` decimal(32,9) COMMENT "预估返还金额" ,
`actual_cash_amount` decimal(32,9) COMMENT "累计实际返现金额" ,
`unbind` bigint COMMENT "是否已解绑 [0: 未解绑 大于0: 已解绑]" ,
`status` int COMMENT "返现状态[0:待生效 1:生效中 2:合约结束]" ,
`close_type` int COMMENT "合约关闭类型 [1:全部返现 2:人工终止 3:用户解绑 4:条件单中止 5:订单已完结]" ,
`closed_time` string COMMENT "合约关闭时间" ,
`closed_by` string COMMENT "合约关闭人" ,
`features` string COMMENT "扩展信息" ,
`version` bigint COMMENT "乐观锁版本" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '交易现金券合约表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_agt_trade_cash_contract_df' 