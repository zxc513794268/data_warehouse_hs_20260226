create external table  sahm_dwd.dwd_sas_trd_statement_trade_info_di ( 
`id` bigint COMMENT "主键" ,
`funds_account` string COMMENT "基金账号" ,
`account_number` string COMMENT "华盛号" ,
`trade_date` string COMMENT "交易日期" ,
`settlement_date` string COMMENT "结算日期" ,
`statement_date` string COMMENT "结单日期" ,
`date_type` int COMMENT "结单类型[1:日,2:月]" ,
`reference` string COMMENT "参考编号" ,
`buy_sell` int COMMENT "买卖方向[1:买, 2:卖]" ,
`purchase_redeem_way` int COMMENT "申赎回方式[ 0:金额 1:份额]" ,
`item_code` string COMMENT "基金代码" ,
`item_english` string COMMENT "基金英文名称" ,
`item_chinese` string COMMENT "基金中文名称" ,
`item_chinese_tradition` string COMMENT "基金繁体名称" ,
`exchange` string COMMENT "交易所" ,
`item_type` int COMMENT "基金类型[1:股票型基金 2:债券 3:货币 4:混合]" ,
`series` string COMMENT "基金净值系列" ,
`ccy` string COMMENT "币种" ,
`units` decimal(32,9) COMMENT "数量" ,
`price` decimal(32,9) COMMENT "价格" ,
`total_amount` decimal(32,9) COMMENT "总金额" ,
`trade_amount` decimal(32,9) COMMENT "交易金额" ,
`fare0` decimal(32,9) COMMENT "华盛收取手续费" ,
`fare1` decimal(32,9) COMMENT "基金公司收取手续费" ,
`fare2` decimal(32,9) COMMENT "费用2" ,
`fare3` decimal(32,9) COMMENT "费用3" ,
`fare4` decimal(32,9) COMMENT "费用4" ,
`fare5` decimal(32,9) COMMENT "费用5" ,
`fare6` decimal(32,9) COMMENT "费用6" ,
`fare7` decimal(32,9) COMMENT "费用7" ,
`fare8` decimal(32,9) COMMENT "费用8" ,
`fare9` decimal(32,9) COMMENT "费用9" ,
`fare10` decimal(32,9) COMMENT "费用10" ,
`fare11` decimal(32,9) COMMENT "费用11" ,
`fare12` decimal(32,9) COMMENT "费用12" ,
`apply_date_time` string COMMENT "发起时间" ,
`table_id` bigint COMMENT "来源表ID" ,
`table_name` string COMMENT "来源表名字" ,
`order_type` int COMMENT "订单类型[1：结单日当日的交易（已上报）订单，2：已结算的订单，3：已上报还未清算交收的订单]" ,
`status` int COMMENT "状态[0:无效 1:有效]" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "修改时间" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "修改人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '统一结单：交易明细'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_trd_statement_trade_info_di' 