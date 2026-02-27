create external table  sahm_dwd.dwd_sa_pty_customer_investment_profile_di ( 
`id` bigint COMMENT "主键" ,
`member_id` bigint COMMENT "用户id" ,
`related_type` int COMMENT "关联类型[1:开户资料,2客户资料,3补开沙股,4补开美股]" ,
`related_id` bigint COMMENT "关联ID" ,
`attr_type` int COMMENT "属性类型[请参考当地枚举类]" ,
`attr_key` string COMMENT "属性" ,
`attr_value` string COMMENT "属性值" ,
`display_no` int COMMENT "排序号" ,
`status` int COMMENT "数据状态[0:无效,1:有效]" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '客户资料投资状况表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sa_pty_customer_investment_profile_di' 