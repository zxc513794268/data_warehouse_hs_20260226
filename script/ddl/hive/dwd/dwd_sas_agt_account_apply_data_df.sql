create external table  sahm_dwd.dwd_sas_agt_account_apply_data_df ( 
`id` bigint COMMENT "id[pk]" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`apply_id` bigint COMMENT "关联申请ID（关联account_apply表）" ,
`member_id` bigint COMMENT "用户ID" ,
`hs_no` bigint COMMENT "华盛号" ,
`market_type` bigint COMMENT "开通市场" ,
`sub_market_type` bigint COMMENT "市场子类型" ,
`id_kind` int COMMENT "证件类型 [1:美国驾照,2:护照 Passport,3:INS永久居民外国人卡]" ,
`id_no` string COMMENT "证件号码" ,
`name` string COMMENT "阿语名称（拼接后的名称，只用于查询）" ,
`name_en` string COMMENT "英语名称（拼接后的名称，只用于查询）" ,
`mobile_area_code` string COMMENT "电话区号" ,
`mobile` string COMMENT "手机号" ,
`email` string COMMENT "邮箱" ,
`nationality_code` string COMMENT "国籍地区 [CHN，HKG，MAC，TWN, DEU]" ,
`gender` int COMMENT "性别 [0:其他,1:先生,2:女士]" ,
`birth_date` string COMMENT "出生日期" ,
`status` int COMMENT "状态[0:无效，1:有效]" ,
`features` string COMMENT "拓展字段" ,
`features_version` int COMMENT "拓展字段版本" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '开户申请数据表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_account_apply_data_df' 