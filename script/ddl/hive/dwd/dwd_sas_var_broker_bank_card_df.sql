create external table  sahm_dwd.dwd_sas_var_broker_bank_card_df ( 
`id` int COMMENT "" ,
`bank_name` string COMMENT "阿语银行名称" ,
`bank_name_en` string COMMENT "英文银行名称" ,
`bank_type` string COMMENT "银行编码类型" ,
`bank_info_id` int COMMENT "标准银行id" ,
`account_no` string COMMENT "账户号" ,
`account_name` string COMMENT "账户名" ,
`bank_bic` string COMMENT "bic/swift code" ,
`currency_bit` int COMMENT "币种位[bit0:SAR;bit1:USD]" ,
`security_bank_code` string COMMENT "柜台证券交易银行代码" ,
`flag_bit` int COMMENT "[bit0:支持子账户;bit1:支持入金;bit2:支持出金]" ,
`flag_version` int COMMENT "flagBit版本" ,
`features` string COMMENT "features" ,
`features_version` int COMMENT "features版本号" ,
`status` int COMMENT "[0:禁用;1:启用]" ,
`remark` string COMMENT "备注" ,
`updated_by` string COMMENT "更新人" ,
`updated_date` string COMMENT "更新日期" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建日期" ,
`order_no` int COMMENT "排序编号" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '公司银行'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_var_broker_bank_card_df' 