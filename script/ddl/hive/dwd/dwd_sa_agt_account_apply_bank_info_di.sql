create external table  sahm_dwd.dwd_sa_agt_account_apply_bank_info_di ( 
`id` bigint COMMENT "id[pk]" ,
`apply_id` bigint COMMENT "关联申请ID（关联account_apply表）" ,
`member_id` bigint COMMENT "用户ID" ,
`bank_info_id` bigint COMMENT "银行ID" ,
`bank_name` string COMMENT "银行名称" ,
`branch_name` string COMMENT "支行名称" ,
`currency` string COMMENT "币种" ,
`acount_name` string COMMENT "账户名称" ,
`acount_no` string COMMENT "卡号" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" ,
`bic_code` string COMMENT "bic/swift code,多个以半角逗号隔开" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '开户银行数据表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sa_agt_account_apply_bank_info_di' 