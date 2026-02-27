create external table  sahm_dwd.dwd_sas_pub_market_channel_ad_df ( 
`id` int COMMENT "pk" ,
`channel_id` bigint COMMENT "渠道Id" ,
`ad_partner` string COMMENT "ad partner，e.g.Google AdWords" ,
`ad_campaign` string COMMENT "campaign，e.g.大抽獎" ,
`ad_channel_name` string COMMENT "channel，e.g.Youtube" ,
`platform_type` int COMMENT "平台类型，1-BranchIO 2-Appsflyer" ,
`remark` string COMMENT "备注" ,
`deleted` int COMMENT "是否删除" ,
`created_by` string COMMENT "创建人员" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人员" ,
`updated_time` string COMMENT "更新时间" ,
`ad_agency` string COMMENT "广告代理商,只是 AppsFlyer 有数据" ,
`ad_campaign_id` string COMMENT "广告系列活动ID" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '广告渠道表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_pub_market_channel_ad_df' 