create external table  sahm_dwd.dwd_sas_agt_member_arrival_refund_df ( 
`id` int COMMENT "" ,
`member_id` int COMMENT "客户id" ,
`arrival_record_id` int COMMENT "到账id" ,
`broker_card_no` string COMMENT "退款公司银行账号" ,
`broker_bank_name` string COMMENT "公司银行名称" ,
`arrival_remark` string COMMENT "到账备注" ,
`beneficiary_account` string COMMENT "收款人账户" ,
`beneficiary_bank_name` string COMMENT "收款银行名称" ,
`beneficiary_name` string COMMENT "收款账户名称" ,
`beneficiary_bic` string COMMENT "收款账户bic" ,
`beneficiary_bank_region` string COMMENT "客户银行账号地区编码[SAU]" ,
`amount` decimal(32,9) COMMENT "退款金额" ,
`currency` string COMMENT "退款币种" ,
`included_fee` decimal(32,9) COMMENT "手续费" ,
`refund_type` int COMMENT "退款方式[1:API;2:手动]" ,
`refund_process_type` int COMMENT "退款流程类型[0:普通退款;1:特殊退款]" ,
`created_date` string COMMENT "创建日期" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" ,
`updated_date` string COMMENT "更新日期" ,
`status` int COMMENT "退款状态[0:待处理;1:处理中;2:已退款;3:已驳回]" ,
`flag_bit` int COMMENT "flagBit" ,
`flag_version` int COMMENT "flagBit版本" ,
`remark` string COMMENT "备注" ,
`features` string COMMENT "features" ,
`cert` string COMMENT "退款凭证文件" ,
`end_date` string COMMENT "完成日期" ,
`end_by` string COMMENT "完成人" ,
`arrival_date` string COMMENT "到账时间" ,
`arrival_info` string COMMENT "到账信息json" ,
`node_code` string COMMENT "transferInfo节点代码" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '退款记录表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_member_arrival_refund_df' 