create external table  sahm_dwd.dwd_sas_var_option_security_definition_df ( 
`id` bigint COMMENT "主键id" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`stock_code` string COMMENT "" ,
`data_type` string COMMENT "证券类型" ,
`security_name` string COMMENT "名称" ,
`option_type` string COMMENT "P,C 看跌,看涨" ,
`expire_date` string COMMENT "到期日" ,
`strike_price` decimal(32,9) COMMENT "行使价" ,
`market_type` int COMMENT "市场" ,
`parent_code` string COMMENT "从属股票" ,
`status` int COMMENT "" ,
`lot_size` int COMMENT "合约数" ,
`created_time` string COMMENT "" ,
`updated_time` string COMMENT "" ,
`underlying_ticker` string COMMENT "交割股票" ,
`bloomberg_global_id` string COMMENT "彭博code" ,
`multiplier` decimal(32,9) COMMENT "合约乘数、合约单位" ,
`option_expiry_type` string COMMENT "行权方式(A:美式,E:欧式)" ,
`option_security_type` string COMMENT "期权类型，S:股票期权，I:指数期权" ,
`settlement_type` string COMMENT "交割方式，P:实物交割，C:现金交割" ,
`expiration_type` string COMMENT "到期周期类型 
0:Unknown
2:Weekly 
3:Monthly, standard
4:Quarterly
19:Monthly, end of month" ,
`tick_size` string COMMENT "价差" ,
`exchange` string COMMENT "交易所" ,
`settlement_date_type` string COMMENT "结算周期类型 AM PM" ,
`settlement_type2` string COMMENT "交割类型" ,
`last_trade_date` string COMMENT "最后交易日" ,
`real_expiration_date` string COMMENT "实际到期日(用来应对公司行动后期权到期日变化的场景)" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_var_option_security_definition_df' 