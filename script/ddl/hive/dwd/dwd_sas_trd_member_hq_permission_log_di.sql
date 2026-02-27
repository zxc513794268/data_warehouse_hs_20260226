create external table  sahm_dwd.dwd_sas_trd_member_hq_permission_log_di ( 
`id` int COMMENT "" ,
`permission` int COMMENT "会员行情权限[1:basic,2:allus,3:arcabook,4:totalview,5:bestPricePrivate,6:marketDepthPrivate,7:premiumPrivate,8:bestPriceBusiness,9:marketDepthBusiness,10:premiumBusiness,11:options]" ,
`oper_action` int COMMENT "操作动作[1:新增,2:延长,3:缩短,4:启用,5:禁用]" ,
`member_id` int COMMENT "会员ID" ,
`days` int COMMENT "权限变化天数" ,
`remark` string COMMENT "备注" ,
`created_date` string COMMENT "创建时间" ,
`created_by` string COMMENT "操作人" ,
`device_type` int COMMENT "设备类型[1:移动端,2:PC端]" ,
`oper_source` int COMMENT "操作来源[1:人工,2:卡券,3:行情商城]" ,
`source_id` string COMMENT "来源id" ,
`features` string COMMENT "扩展json字段" ,
`version` int COMMENT "版本号" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '会员行情权限操作流水表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_trd_member_hq_permission_log_di' 