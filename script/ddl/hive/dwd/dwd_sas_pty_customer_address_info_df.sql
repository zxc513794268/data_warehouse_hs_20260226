create external table  sahm_dwd.dwd_sas_pty_customer_address_info_df ( 
`id` bigint COMMENT "PK" ,
`member_id` bigint COMMENT "用户id" ,
`related_type` int COMMENT "关联类型[1:开户资料,2客户资料,3补开沙股,4补开美股]" ,
`related_id` bigint COMMENT "关联ID" ,
`address_type` bigint COMMENT "地址子类型(千位为type)[1:证件地址,2:住宅地址,3:通讯地址,4:公司地址],例[1001:开户资料证件地址]" ,
`address_source` int COMMENT "地址来源，0:用户填写、1.谷歌地图、2.谷歌地图&用户填写、3.ELM" ,
`country` string COMMENT "国家" ,
`province` string COMMENT "省级" ,
`city` string COMMENT "市级" ,
`district` string COMMENT "区级" ,
`detail` string COMMENT "详细地址" ,
`address` string COMMENT "完整地址，只作展示[省+市+区+详细地址]" ,
`postal_code` string COMMENT "邮政编号" ,
`features` string COMMENT "次要字段" ,
`features_version` int COMMENT "拓展字段版本" ,
`status` int COMMENT "数据状态[0:无效,1:有效]" ,
`flag_bit` bigint COMMENT "flag_bit" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '客户地址信息表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pty_customer_address_info_df' 