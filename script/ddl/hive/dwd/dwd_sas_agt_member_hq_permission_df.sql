create external table  sahm_dwd.dwd_sas_agt_member_hq_permission_df ( 
`id` int COMMENT "id[PK]" ,
`member_id` int COMMENT "会员id" ,
`permission` int COMMENT "会员行情权限[1:basic,2:allus,3:arcabook,4:totalview,5:bestPricePrivate,6:marketDepthPrivate,7:premiumPrivate,8:bestPriceBusiness,9:marketDepthBusiness,10:premiumBusiness,11:options]" ,
`device_type` int COMMENT "设备类型[1:移动端,2:PC端]" ,
`status` int COMMENT "权限状态[0:无效,1:有效]" ,
`start_date` string COMMENT "权限开始时间" ,
`end_date` string COMMENT "权限结束时间" ,
`is_forever` int COMMENT "是否永久[0:否,1:是]" ,
`remark` string COMMENT "备注" ,
`created_date` string COMMENT "创建时间" ,
`updated_date` string COMMENT "更新时间" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '会员行情权限表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_member_hq_permission_df' 