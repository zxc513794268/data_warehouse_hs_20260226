create external table  sahm_dwd.dwd_sas_pty_customer_identity_info_df ( 
`id` bigint COMMENT "" ,
`member_id` bigint COMMENT "用户id" ,
`related_type` int COMMENT "关联类型[1:开户资料,2客户资料,3补开沙股,4补开美股]" ,
`related_id` bigint COMMENT "关联ID" ,
`id_kind` int COMMENT "证件类型" ,
`id_no` string COMMENT "证件号码" ,
`id_card_front` string COMMENT "身份证正面" ,
`id_card_back` string COMMENT "身份证反面" ,
`id_card_address` string COMMENT "证件地址" ,
`id_no_end_date` string COMMENT "证件号到期时间" ,
`id_no_date` string COMMENT "证件号发放时间" ,
`validity_period` string COMMENT "证件有效期" ,
`issuing_authority` string COMMENT "发证机关" ,
`issue_certificate_place` string COMMENT "证件签发地" ,
`main_flag` int COMMENT "是否当前默认身份信息[0否，1是]" ,
`features` string COMMENT "额外参数" ,
`features_version` int COMMENT "额外参数 版本号" ,
`status` int COMMENT "状态[0:无效 1:有效]" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" ,
`birth_date_hijri_str` string COMMENT "出生日期-回历" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '客户身份信息表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pty_customer_identity_info_df' 