create external table  sahm_dwd.dwd_sas_agt_member_money_deposit_df ( 
`id` int COMMENT "" ,
`member_id` int COMMENT "平台会员id" ,
`amount` decimal(32,9) COMMENT "申请金额" ,
`actual_amount` decimal(32,9) COMMENT "实际申请金额" ,
`currency` string COMMENT "币种" ,
`fund_account` string COMMENT "资金账号" ,
`sub_account_no` string COMMENT "子账号" ,
`sub_account_name` string COMMENT "子账户名称" ,
`charge_type` int COMMENT "1:子账户入金;2:手动入金;3:Apple pay" ,
`receiver_bank_account` string COMMENT "收款银行账户" ,
`receiver_bank_name` string COMMENT "收款银行名称" ,
`receiver_bank_code` string COMMENT "柜台银行编码" ,
`receiver_bank_id` int COMMENT "收款银行id" ,
`status` int COMMENT "[0:待处理;1:处理中;2:已到账;3:已退款;4:已驳回;5:已虚增未到账]" ,
`sell_channel` bigint COMMENT "来源渠道" ,
`flag_bit` int COMMENT "[bit0:直接入金;bit1:虚增入金;bit2:存在UC;bit3-5:Lean查询;bit6::强制一审;bit7:强制AML审;bit8:强制二审;bit9:订正;bit10:是否发生订正;bit11:已销户;bit12:KYC审核通过,bit13:要求KYC;bit14:需要换汇]" ,
`flag_version` int COMMENT "flagBit版本" ,
`features` string COMMENT "features" ,
`features_version` int COMMENT "features_version版本" ,
`business_date` string COMMENT "营业日" ,
`updated_by` string COMMENT "更新人" ,
`created_date` string COMMENT "创建日期" ,
`created_by` string COMMENT "创建人" ,
`updated_date` string COMMENT "更新日期" ,
`end_by` string COMMENT "入金完成处理人" ,
`end_date` string COMMENT "入金完成处理时间" ,
`actual_complete_time` string COMMENT "实际完成时间" ,
`actual_complete_by` string COMMENT "实际完成人" ,
`bss_money_charge_id` int COMMENT "柜台入金表id" ,
`arrival_record_id` int COMMENT "到账记录id" ,
`arrival_date` string COMMENT "到账时间" ,
`debit_bank_account` string COMMENT "扣款银行账号" ,
`debit_account_name` string COMMENT "汇款人账户名字，与到账记录保持一致" ,
`debit_bank_region_code` string COMMENT "客户汇款银行地区编码" ,
`debit_bank_bic` string COMMENT "客户汇款银行bic" ,
`node_code` string COMMENT "当前审核环节的编码值与process_transfer_infoz中的node_code一致" ,
`arrival_cert` string COMMENT "到账凭证, 多张以逗号隔开" ,
`remark` string COMMENT "备注" ,
`step_status` int COMMENT "步骤状态[1:入金成功,2:等待到账;3:需KYC;4:大额审核;5:入金中;6:需退款;7:入金失败]" ,
`order_no` string COMMENT "外部订单号, 与入金相关支付、到账关联参考号" ,
`arrival_business_no` string COMMENT "到账流水参考号" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '入金记录表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_member_money_deposit_df' 