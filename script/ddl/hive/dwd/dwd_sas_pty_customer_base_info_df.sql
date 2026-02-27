create external table  sahm_dwd.dwd_sas_pty_customer_base_info_df ( 
`id` bigint COMMENT "PK" ,
`member_id` bigint COMMENT "用户id" ,
`hs_no` string COMMENT "华盛号" ,
`customer_type` int COMMENT "用户类型[1:个人用户，2:企业用户]" ,
`name` string COMMENT "客户姓名" ,
`english_name` string COMMENT "英文名" ,
`email` string COMMENT "邮箱" ,
`mobile_code` string COMMENT "手机区号 [USA, CAN, HKG....]" ,
`mobile` string COMMENT "手机号" ,
`nationality_code` string COMMENT "国籍地区 [CHN，HKG，MAC，TWN, DEU]" ,
`gender` int COMMENT "性别 [0:其他,1:先生,2:女士]" ,
`birth_date` string COMMENT "出生日期" ,
`opened_time` string COMMENT "开户时间" ,
`opened_type` int COMMENT "开户类型" ,
`flag_bit` bigint COMMENT "flag_bit" ,
`flag_version` int COMMENT "flag_bit版本号" ,
`features` string COMMENT "拓展字段" ,
`features_version` int COMMENT "拓展字段版本" ,
`status` int COMMENT "是否有效[1:有效,0:无效]" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" ,
`market_flag` bigint COMMENT "市场标识" ,
`source` int COMMENT "客户申请来源 0-线上开户 1-线下开户" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '客户基本信息表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pty_customer_base_info_df' 