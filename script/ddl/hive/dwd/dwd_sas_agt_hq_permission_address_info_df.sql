create external table  sahm_dwd.dwd_sas_agt_hq_permission_address_info_df ( 
`id` bigint COMMENT "PK" ,
`member_id` int COMMENT "用户id" ,
`type` int COMMENT "地址类型[1:美股,2:沙股,3:期权]" ,
`sub_type` int COMMENT "地址子类型[1:证件地址,2:住宅地址,3:通讯地址,4:公司地址,5:学校地址]" ,
`related_id` bigint COMMENT "关联ID(行情声明详情记录ID)" ,
`country` string COMMENT "国家code" ,
`province` string COMMENT "省级code" ,
`city` string COMMENT "市级code" ,
`district` string COMMENT "区级code" ,
`detail` string COMMENT "详细地址" ,
`address` string COMMENT "完整地址" ,
`postal_code` string COMMENT "邮政编码" ,
`ext1` string COMMENT "预留字段1" ,
`ext2` string COMMENT "预留字段2" ,
`status` int COMMENT "是否有效[1:有效,0:无效]" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" ,
`flag_bit` bigint COMMENT "flag_bit[1:province与city字段是文本]" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '客户地址信息'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_hq_permission_address_info_df' 