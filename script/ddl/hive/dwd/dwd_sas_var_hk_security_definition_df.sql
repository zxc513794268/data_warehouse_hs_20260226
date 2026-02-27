create external table  sahm_dwd.dwd_sas_var_hk_security_definition_df ( 
`id` int COMMENT "" ,
`stock_code` string COMMENT "" ,
`type` string COMMENT "" ,
`market_code` string COMMENT "" ,
`isin_code` string COMMENT "" ,
`instrument_type` string COMMENT "" ,
`security_sub_type` string COMMENT "股票详细类型" ,
`spread_table_code` string COMMENT "" ,
`security_short_name` string COMMENT "" ,
`currency_code` string COMMENT "" ,
`security_name_gccs` string COMMENT "" ,
`security_name_gb` string COMMENT "" ,
`lot_size` int COMMENT "" ,
`previous_closing_price` int COMMENT "" ,
`short_sell_flag` string COMMENT "" ,
`cas_flag` string COMMENT "" ,
`vcm_flag` string COMMENT "" ,
`ccass_flag` string COMMENT "" ,
`dummy_security_flag` string COMMENT "" ,
`test_security_flag` string COMMENT "" ,
`stamp_duty_flag` string COMMENT "" ,
`listing_date` int COMMENT "" ,
`delisting_date` int COMMENT "" ,
`free_text` string COMMENT "" ,
`efn_flag` string COMMENT "" ,
`accrued_interest` int COMMENT "" ,
`coupon_rate` int COMMENT "" ,
`conversion_ratio` int COMMENT "" ,
`strike_price` int COMMENT "" ,
`strike_price2` int COMMENT "" ,
`maturity_date` int COMMENT "" ,
`call_put_flag` string COMMENT "" ,
`style` string COMMENT "" ,
`warrant_type` string COMMENT "" ,
`call_price` int COMMENT "" ,
`no_underlying_securities` int COMMENT "" ,
`decimals_in_call_price` int COMMENT "" ,
`underlying_security_code` int COMMENT "" ,
`entitlement` int COMMENT "" ,
`underlying_security_weight` int COMMENT "" ,
`decimals_in_entitlement` int COMMENT "" ,
`no_warrants_per_entitlement` int COMMENT "" ,
`suspension_indicator` int COMMENT "2 Trading Halt or Suspend 3 Resume" ,
`pos_flag` string COMMENT "" ,
`pos_lower_limit` int COMMENT "" ,
`pos_upper_limit` int COMMENT "" ,
`cn_spell` string COMMENT "" ,
`cn_spell_abbr` string COMMENT "" ,
`created_date` string COMMENT "" ,
`updated_date` string COMMENT "" ,
`common_name1` string COMMENT "常用名1" ,
`common_name2` string COMMENT "常用名2" ,
`valid_status` int COMMENT "有效状态" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '证券定义 
一般在早上开市之前收到消息后立即更新证券定义 

已经存在证券的记录 就更新
不存在的插入'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_var_hk_security_definition_df' 