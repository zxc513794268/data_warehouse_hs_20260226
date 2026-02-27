create external table  sahm_dwd.dwd_sas_agt_member_bank_card_df ( 
`id` int COMMENT "" ,
`bank_name` string COMMENT "阿语银行名称" ,
`bank_name_en` string COMMENT "英语银行名" ,
`branch_bank_name` string COMMENT "支行名称" ,
`bank_type` string COMMENT "银行类型" ,
`region_code` string COMMENT "银行所属地国家编码" ,
`bank_info_id` int COMMENT "标准银行" ,
`member_id` int COMMENT "客户id" ,
`card_no` string COMMENT "卡号" ,
`account_name` string COMMENT "英文名称" ,
`bank_bic` string COMMENT "swift code" ,
`swift_code` string COMMENT "swift编码" ,
`currency_bit` int COMMENT "[bit0:SAR;bit1:USD]" ,
`status` int COMMENT "[0:作废;1:正常]" ,
`flag_bit` int COMMENT "[bit0:出金成功;]" ,
`flag_version` int COMMENT "flagBit版本" ,
`features` string COMMENT "features" ,
`features_version` int COMMENT "features_version版本" ,
`payee_address` string COMMENT "收款人地址" ,
`bank_address` string COMMENT "开户行地址" ,
`created_date` string COMMENT "创建日期" ,
`created_by` string COMMENT "创建人" ,
`updated_date` string COMMENT "更新日期" ,
`updated_by` string COMMENT "更新人" ,
`cert_images` string COMMENT "凭证图片（多个路径，逗号分隔）" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '客户银行卡'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_member_bank_card_df' 