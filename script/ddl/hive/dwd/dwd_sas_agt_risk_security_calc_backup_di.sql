create external table  sahm_dwd.dwd_sas_agt_risk_security_calc_backup_di ( 
`id` bigint COMMENT "主键id" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`EXCHANGE_TYPE` string  COMMENT "市场",
`CURRENCY` string  COMMENT "币种",
`balance_log_date` int COMMENT "营业日切日期" ,
`account_owner_id` bigint COMMENT "客户号" ,
`base_money_account_id` bigint COMMENT "资金号" ,
`money_type` int COMMENT "币种" ,
`market` int COMMENT "市场" ,
`stock_code` string COMMENT "证券代码" ,
`corp_action_value` decimal(32,9) COMMENT "公司行动在途资产" ,
`corp_action_init_margin` decimal(32,9) COMMENT "公司行动初保" ,
`corp_action_mainten_margin` decimal(32,9) COMMENT "公司行动维保" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "更新时间" ,
`create_by` string COMMENT "创建人" ,
`update_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '风控证券计算备份表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_risk_security_calc_backup_di' 