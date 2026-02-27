create external table  sahm_dwd.dwd_sas_acc_customer_fund_account_df ( 
`id` bigint COMMENT "id[PK]" ,
`member_id` bigint COMMENT "会员id" ,
`bss_account` string COMMENT "bss柜台账号" ,
`fund_account` string COMMENT "资金账号" ,
`type` int COMMENT "资金帐号类型 【0: 现金 1：保证金 2：综合】" ,
`trade_type` int COMMENT "交易类型[1:股票；2:投资]" ,
`main_flag` int COMMENT "主资金帐号【0: 非主 1：主】" ,
`market_flag` int COMMENT "市场标识" ,
`money_flag` int COMMENT "币种标识" ,
`admin_restriction_flag` bigint COMMENT "admin限制Flag bit" ,
`flag_bit` int COMMENT "[0:沙特融资权限开通;]" ,
`flag_version` int COMMENT "flagBit版本号" ,
`status` int COMMENT "状态[0-无效 1-正常]" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" ,
`front_restriction_flag` bigint COMMENT "app限制Flag bit" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户资金账户表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_acc_customer_fund_account_df' 