create external table  sahm_dwd.dwd_sas_chn_member_attribution_node_ad_df ( 
`id` bigint COMMENT "PK" ,
`member_id` bigint COMMENT "用户ID" ,
`node_type` int COMMENT "归因节点类型 [0:最终归因,1:注册,2:登录转绑,3:开户,4:入资产,31:开户-SA,32:开户-US]" ,
`channel_id` bigint COMMENT "匹配的渠道号" ,
`ad_event` int COMMENT "广告事件 [1:注册,2:开户,3:回流,4:入资]" ,
`ad_partner` string COMMENT "对应媒体Media_Source" ,
`ad_agency` string COMMENT "对应代理商partner" ,
`ad_campaign_id` string COMMENT "对应广告系列ID" ,
`ad_network_account_id` string COMMENT "对应AF账号ID" ,
`ad_set_id` string COMMENT "对应广告组ID" ,
`appsflyer_id` string COMMENT "AF 广告ID，冗余来追查历史数据" ,
`details` string COMMENT "完整的广告信息" ,
`deleted` int COMMENT "作废/删除 0:false,1:true" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '归因节点关联广告信息表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_chn_member_attribution_node_ad_df' 