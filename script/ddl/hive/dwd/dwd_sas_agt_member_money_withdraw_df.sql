create external table  sahm_dwd.dwd_sas_agt_member_money_withdraw_df ( 
`id` int COMMENT "" ,
`member_id` int COMMENT "客户id" ,
`amount` decimal(32,9) COMMENT "申请金额" ,
`currency` string COMMENT "出金币种" ,
`bss_account` string COMMENT "bss柜台账号" ,
`fund_account` string COMMENT "资金号" ,
`included_fee` decimal(32,9) COMMENT "手续费" ,
`account_name` string COMMENT "账户名" ,
`bank_name` string COMMENT "银行名称" ,
`bank_name_ar` string COMMENT "收款银行名称-阿语" ,
`member_card_no` string COMMENT "客户银行卡号" ,
`member_card_bic` string COMMENT "客户银行卡bic/swift code" ,
`broker_bank_no` string COMMENT "公司银行账号" ,
`broker_bank_name` string COMMENT "公司银行账户名" ,
`status` int COMMENT "状态[0待处理，1处理中，2已处理，3已驳回，4已撤销, 5:已提交,6:已废弃]" ,
`remit_type` int COMMENT "支付方式,0:ANB-API,1:人工退回;2:SAB-API" ,
`sell_channel` bigint COMMENT "来源渠道" ,
`cert` string COMMENT "出金凭证" ,
`flag_bit` int COMMENT "flagBit[bit0:支付锁定;bit1:Lean查询;bit2-bit3:暂时空置;bit4:订正;bit5:强制一审;bit6:强制二审;bit7:是否发生订正;bit8:客户已销户;]" ,
`flag_version` int COMMENT "flagBit版本" ,
`features` string COMMENT "features" ,
`features_version` int COMMENT "features_version版本" ,
`updated_by` string COMMENT "更新人" ,
`updated_date` string COMMENT "更新日期" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建日期" ,
`end_by` string COMMENT "完成人" ,
`end_date` string COMMENT "完成日期" ,
`remark` string COMMENT "备注" ,
`business_date` string COMMENT "出金营业日" ,
`node_code` string COMMENT "transferInfo节点代码" ,
`bank_channel` string COMMENT "银行汇出银行API通道:ANB,SARIE,SABB,RGTS-Oversa,RGTS-Local,Swift,IPS" ,
`member_bank_region` string COMMENT "客户银行账号地区编码[SAU]" ,
`payment_status` int COMMENT "出金支付状态[-1:支付待发起;0:支付失败;1:支付待处理;2:支付处理中;3:支付成功]" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_member_money_withdraw_df' 