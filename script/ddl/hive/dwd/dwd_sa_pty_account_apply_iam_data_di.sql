create external table  sahm_dwd.dwd_sa_pty_account_apply_iam_data_di ( 
`id` bigint COMMENT "id[pk]" ,
`apply_id` bigint COMMENT "关联申请ID（关联account_apply表）" ,
`member_id` bigint COMMENT "用户ID" ,
`id_no` string COMMENT "证件号码" ,
`customer_language` string COMMENT "客户语言" ,
`name` string COMMENT "名称" ,
`name_en` string COMMENT "英文名称" ,
`birth_date` string COMMENT "出生日期-公历DD/MM/YY" ,
`birth_date_hijri` string COMMENT "出生日期-回历DD/MM/YY" ,
`country` string COMMENT "国籍" ,
`country_sau` string COMMENT "国籍-阿语" ,
`country_numeric` string COMMENT "国籍-数字代码[TCC内部格式]" ,
`country_code` string COMMENT "国籍代码[Alpha-3 code]" ,
`gender` string COMMENT "性别" ,
`first_name` string COMMENT "First Name" ,
`first_name_sau` string COMMENT "First Name in Arabi" ,
`family_name` string COMMENT "Family Name" ,
`family_name_sau` string COMMENT "Family Name in Arabic" ,
`father_name` string COMMENT "Father Name" ,
`father_name_sau` string COMMENT "Father Name in Arabic" ,
`grand_father_name` string COMMENT "Grandfather Name" ,
`grand_father_name_sau` string COMMENT "Grandfather Name in Arabic" ,
`id_no_date` string COMMENT "证件发行日期-公历DD/MM/YY" ,
`id_no_date_hijri` string COMMENT "证件发行日期-回历DD/MM/YY" ,
`id_no_address` string COMMENT "证件发行地" ,
`id_no_address_sau` string COMMENT "证件发行地-阿语" ,
`iqama_end_date` string COMMENT "Iqama到期" ,
`iqama_end_date_hijri` string COMMENT "Iqama到期-回历" ,
`id_no_end_date` string COMMENT "ID证件到期" ,
`id_no_end_date_hijri` string COMMENT "ID证件到期-回历" ,
`features` string COMMENT "拓展字段" ,
`original_info` string COMMENT "接口返回的原始信息" ,
`status` int COMMENT "状态[0:作废，1:正常]" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" ,
`biz_type` int COMMENT "业务类型 1:开户申请  2:资料修改" ,
`provider` int COMMENT "厂商[0:填入 1:TCC,2:ELM 3.IDENFO]" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '开户iam表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_pty_account_apply_iam_data_di' 