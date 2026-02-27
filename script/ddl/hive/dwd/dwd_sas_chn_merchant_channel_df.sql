create external table  sahm_dwd.dwd_sas_chn_merchant_channel_df ( 
`id` bigint COMMENT "PK" ,
`merchant_id` bigint COMMENT "MerchantID" ,
`channel_id` bigint COMMENT "ChannelID" ,
`rule_type` int COMMENT "渠道使用的结算规则 [1:CPA,2:CPS]" ,
`name` string COMMENT "名称，简约代表渠道用处" ,
`share_link` string COMMENT "分享长链接" ,
`share_link_short` string COMMENT "分享短链" ,
`share_link_short_id` bigint COMMENT "短链 关联ID" ,
`remark` string COMMENT "备注信息" ,
`deleted` int COMMENT "软删除[0:N,1:Y]" ,
`created_by` string COMMENT "created by which account" ,
`created_time` string COMMENT "created time" ,
`updated_by` string COMMENT "updated by which account" ,
`updated_time` string COMMENT "updated time" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '商户渠道关联表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_chn_merchant_channel_df' 