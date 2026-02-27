create external table  sahm_dwd.dwd_sas_agt_quote_statement_data_df ( 
`id` bigint COMMENT "id" ,
`member_id` bigint COMMENT "用户ID" ,
`type` int COMMENT "声明类型[0:美股,1:沙股,2:期权]" ,
`status` int COMMENT "状态[0:作废,1:有效]" ,
`ac_type` int COMMENT "开户类型 FlagBit" ,
`ac_sub_type` int COMMENT "开户子类型 FlagBit" ,
`name` string COMMENT "姓名" ,
`country_code` string COMMENT "国籍" ,
`employer_country_code` string COMMENT "公司所在国家" ,
`mobile_code` string COMMENT "三位码" ,
`mobile` string COMMENT "手机号码" ,
`email` string COMMENT "邮箱" ,
`address` string COMMENT "通讯地址, 全文" ,
`address_id` bigint COMMENT "通讯地址关联ID" ,
`employment_status` int COMMENT "工作状况" ,
`occupation` int COMMENT "职业" ,
`position` int COMMENT "职位" ,
`position_other` string COMMENT "职位，当用户选择‘其他’选项时，自己标注具体的职位" ,
`position_desc` string COMMENT "职位描述" ,
`company_name` string COMMENT "公司名称" ,
`company_address` string COMMENT "公司地址, 全文" ,
`company_address_id` bigint COMMENT "公司地址关联ID" ,
`school_name` string COMMENT "学校名称" ,
`school_address` string COMMENT "学校地址, 全文" ,
`school_address_id` bigint COMMENT "学校地址关联ID" ,
`pdf_path` string COMMENT "PDF相对路径" ,
`questions` string COMMENT "问题" ,
`version` bigint COMMENT "数据版本号" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" ,
`address_country_code` string COMMENT "地址所在国家" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '行情声明详情表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_quote_statement_data_df' 