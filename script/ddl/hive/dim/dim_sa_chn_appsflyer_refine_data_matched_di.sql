CREATE EXTERNAL TABLE if not exists `sahm_dim`.`dim_sa_chn_appsflyer_refine_data_matched_di`(
`init_date` string COMMENT '广告数据事件日期',
`provider` int COMMENT '广告来源:2-AppsFlyer',
`ad_partner` string COMMENT '广告父位（对应上游mediasource,空值处理为none)',
`ad_campaign_id` string COMMENT '广告系列活动ID（对应上游campaignid）',
`ad_agency` string COMMENT '广告代理商（对应上游partner）',
`network_account_id` string COMMENT '广告账户id（对应上游net_account_id）',
`channel_id` string COMMENT '匹配后渠道',
`created_by` string COMMENT '创建人',
`updated_by` string COMMENT '更新人',
`created_time` timestamp COMMENT '创建时间',
`updated_time` timestamp COMMENT '更新时间'
)COMMENT '沙特AppsFlyer广告四要素匹配后数据表'
PARTITIONED BY (
`ds` string)
ROW FORMAT SERDE
'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';