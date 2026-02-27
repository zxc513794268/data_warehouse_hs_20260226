create external table  sahm_dwd.dwd_sas_chn_member_attribution_node_df ( 
`id` bigint COMMENT "PK" ,
`member_id` bigint COMMENT "用户ID" ,
`node_type` int COMMENT "归因节点类型 [0:最终归因, 1:注册, 2:登录转绑, 3:开户, 4:入资产]" ,
`node_time` string COMMENT "节点业务完成时间" ,
`node_channel` bigint COMMENT "节点自身归因结果" ,
`channel_type` int COMMENT "渠道类型  [1. 自然渠道，2. 非自然渠道]" ,
`channel_ad` int COMMENT "0/1 是否广告渠道" ,
`channel_id` bigint COMMENT "渠道号" ,
`attribution_type` int COMMENT "归因类型 0:DEFAULT 1:INVITED 2:AD" ,
`attribution_time` string COMMENT "归因触发时间" ,
`registration_time` string COMMENT "注册时间" ,
`remark` string COMMENT "备注" ,
`features` string COMMENT "扩展信息，开户邀请，注册邀请 标识" ,
`features_version` int COMMENT "乐观锁版本号" ,
`deleted` int COMMENT "作废/删除 0: false, 1: true，default 0 一般用不着" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户归因节点信息表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_chn_member_attribution_node_df' 