create external table  sahm_dwd.dwd_sas_agt_risk_notify_df ( 
`id` bigint COMMENT "" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`notify_date` string COMMENT "通知日期" ,
`member_id` int COMMENT "会员id" ,
`fund_account` string COMMENT "用户资金账号" ,
`related_id` bigint COMMENT "关联业务id" ,
`market` string COMMENT "股票市场['K':港股;'P':美股]" ,
`currency_type` string COMMENT "币种['CNY':人民币;'HKD':港币 ;'USD':美元;'MCY':Multicurrency;'SAR':沙特币]" ,
`notify_type` int COMMENT "通知类型[1:风险警示；2：追保；3：预平仓；4:平仓]" ,
`notify_time` string COMMENT "通知时间" ,
`flag_bit` bigint COMMENT "flag_bit" ,
`flag_version` int COMMENT "flag_bit版本" ,
`features` string COMMENT "features字段" ,
`features_version` int COMMENT "features版本" ,
`remark` string COMMENT "备注" ,
`created_date` string COMMENT "" ,
`created_by` string COMMENT "" ,
`updated_date` string COMMENT "" ,
`updated_by` string COMMENT "" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户风控通知表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_risk_notify_df' 