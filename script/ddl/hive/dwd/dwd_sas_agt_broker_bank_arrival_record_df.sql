create external table  sahm_dwd.dwd_sas_agt_broker_bank_arrival_record_df ( 
`id` int COMMENT "" ,
`business_no` string COMMENT "业务流水号 全局唯一" ,
`bank_ref_no` string COMMENT "到账记录银行原始参考号" ,
`amount` decimal(32,9) COMMENT "到账金额" ,
`currency` string COMMENT "到账币种" ,
`debit_bank_region_code` string COMMENT "客户汇款银行地区编码" ,
`debit_bank_bic` string COMMENT "扣款人的bic" ,
`debit_bank_name` string COMMENT "扣款银行名称" ,
`debit_bank_account` string COMMENT "扣款银行账号" ,
`debit_account_name` string COMMENT "扣款账户名" ,
`beneficiary_bank_account` string COMMENT "收款账户号" ,
`beneficiary_account_name` string COMMENT "收款账户" ,
`beneficiary_bank_bic` string COMMENT "收款方bic/swift_code" ,
`member_id` int COMMENT "客户id" ,
`sub_bank_account` string COMMENT "子账户号" ,
`sub_account_name` string COMMENT "子账户名" ,
`notify_info` string COMMENT "到账原始信息" ,
`status` int COMMENT "状态[0:待处理;1:处理中;2:已完成]" ,
`matched_flag` int COMMENT "[0:待匹配;1:匹配成功;2:匹配失败]" ,
`flag_bit` int COMMENT "[]" ,
`flag_version` int COMMENT "flagBit版本" ,
`arrival_remark` string COMMENT "到账备注" ,
`arrival_date` string COMMENT "到账时间" ,
`match_remark` string COMMENT "匹配备注" ,
`features` string COMMENT "features" ,
`features_version` int COMMENT "features版本" ,
`matched_by` string COMMENT "匹配执行人" ,
`matched_date` string COMMENT "匹配日期" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建日期" ,
`updated_by` string COMMENT "更新人" ,
`updated_date` string COMMENT "更新日期" ,
`business_date` string COMMENT "入金营业日" ,
`remark` string COMMENT "操作备注" ,
`funds_direction` int COMMENT "[0:未定义;1:入金;2:退款]" ,
`charge_type` int COMMENT "[1:子账户,2:Apple Pay]" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '公司银行到账记录'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_broker_bank_arrival_record_df' 