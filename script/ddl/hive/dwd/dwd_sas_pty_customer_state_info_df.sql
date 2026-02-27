create external table  sahm_dwd.dwd_sas_pty_customer_state_info_df ( 
`id` bigint COMMENT "id[pk]" ,
`member_id` bigint COMMENT "用户ID" ,
`hs_no` string COMMENT "华盛号" ,
`register_time` string COMMENT "注册时间" ,
`opened_time` string COMMENT "首开户时间" ,
`sa_opened_time` string COMMENT "沙股开户时间" ,
`us_opened_time` string COMMENT "美股开户时间" ,
`sa_open_market_status` int COMMENT "沙股市场状态 [同开户表状态:account_apply.status]" ,
`us_open_market_status` int COMMENT "美股市场状态 [同开户表状态:account_apply.status]" ,
`sa_opened_channel` int COMMENT "沙股开户申请渠道" ,
`us_opened_channel` int COMMENT "美股开户申请渠道" ,
`first_deposit_time` string COMMENT "首入金完成时间" ,
`first_deposit_currency` string COMMENT "首入金币种" ,
`first_deposit_actual_amount` decimal(32,9) COMMENT "首笔入金金额" ,
`first_deposit_channel` int COMMENT "首入金申请渠道" ,
`first_stock_deposit_time` string COMMENT "首转股时间" ,
`first_stock_deposit_currency` string COMMENT "首转股币种" ,
`first_stock_deposit_actual_amount` decimal(32,9) COMMENT "首笔转股金额" ,
`first_stock_deposit_channel` int COMMENT "首转股申请渠道" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '客户状态信息表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pty_customer_state_info_df' 