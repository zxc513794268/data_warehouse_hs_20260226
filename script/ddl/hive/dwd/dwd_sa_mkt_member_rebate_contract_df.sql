create external table  sahm_dwd.dwd_sa_mkt_member_rebate_contract_df ( 
`id` bigint COMMENT "记录id" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`member_id` bigint COMMENT "用户id" ,
`member_coupon_id` bigint COMMENT "用户卡券id" ,
`market_type` int COMMENT "市场类型 [1:沙股 2:美股]" ,
`security_types` string COMMENT "支持的交易品种" ,
`currency` string COMMENT "币种类型[SAR:沙特里亚尔, USD:美元] 默认跟随市场" ,
`rebate_ratio` decimal(32,9) COMMENT "单笔订单返佣比例 (0,1]" ,
`max_amount_per_order` decimal(32,9) COMMENT "单笔订单返佣上限金额 [0:无上限 大于0限制单笔最多返x]" ,
`max_rebate_total` decimal(32,9) COMMENT "返佣总金额上限" ,
`rebate_sum` decimal(32,9) COMMENT "累计返佣金额" ,
`contract_start_time` string COMMENT "合约开始时间" ,
`contract_end_time` string COMMENT "合约结束时间" ,
`status` int COMMENT "返佣状态[0:待返佣 1:返佣中 2:返佣结束]" ,
`close_type` int COMMENT "关闭类型 [0:返佣时间到期 1:返佣金额达到上限 2:人工终止]" ,
`closed_time` string COMMENT "关闭时间" ,
`closed_by` string COMMENT "关闭人" ,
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
comment '用户返佣合约表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_member_rebate_contract_df' 