create external table  sahm_dwd.dwd_sas_agt_risk_margin_call_df ( 
`id` bigint COMMENT "PK" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`occur_date` string COMMENT "发生日期" ,
`member_id` bigint COMMENT "用户id" ,
`bss_account` string COMMENT "证券账号" ,
`fund_account` string COMMENT "资金账号" ,
`market` string COMMENT "市场[P,K]" ,
`risk_level` int COMMENT "风险级别[1:风险警示；2：追保；3：预平仓；4:平仓]" ,
`risk_ratio` decimal(32,9) COMMENT "风险比率[港A：MV\PV, 美股：风险比率](填触发监控的值)" ,
`mta_amount` decimal(32,9) COMMENT "Minimum Transfer Amount" ,
`debit_balance` decimal(32,9) COMMENT "负债金额" ,
`margin_limit` decimal(32,9) COMMENT "信用金额" ,
`margin_call` decimal(32,9) COMMENT "追保金额" ,
`init_margin` decimal(32,9) COMMENT "初始保证金" ,
`maintenance_margin` decimal(32,9) COMMENT "维持保证金" ,
`market_value` decimal(32,9) COMMENT "证券市值" ,
`margin_value_per` decimal(32,9) COMMENT "抵押市值" ,
`net_balance` decimal(32,9) COMMENT "账面余额" ,
`notify_time` string COMMENT "通知用户时间" ,
`take_action` int COMMENT "处理方式[1、已通知客戶,2、已替客戶代為平倉,3、其他]" ,
`member_response` int COMMENT "客户回应[1、沒人接聽,2、客人知道賬戶情況,3、客戶先行沽貨,4、入金,5、其他]" ,
`remark` string COMMENT "备注" ,
`status` int COMMENT "状态[0：作废；1：需要追保；2：无需追保]" ,
`audit_status` int COMMENT "审核状态[1:to submit，2:to review；3：to approve；4：approved]" ,
`last_audited_time` string COMMENT "最后审核时间" ,
`last_audited_by` string COMMENT "最后审核人" ,
`features` string COMMENT "次要字段" ,
`features_version` int COMMENT "次要字段版本" ,
`flag_bit` bigint COMMENT "flag_bit" ,
`flag_version` int COMMENT "flag_bit版本" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建时间" ,
`updated_by` string COMMENT "修改人" ,
`updated_date` string COMMENT "修改时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '风控追保信息'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_agt_risk_margin_call_df' 