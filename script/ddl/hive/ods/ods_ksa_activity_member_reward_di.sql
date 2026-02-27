create external table  sahm_ods.ods_ksa_activity_member_reward_di ( 
`id` bigint COMMENT "业务ID" ,
`activity_id` int COMMENT "活动ID" ,
`member_id` int COMMENT "用户ID" ,
`reward_type` int COMMENT "奖励类型 [1:卡券 2:周年庆兑换资格 3:周年庆大奖]" ,
`reward_ids` string COMMENT "奖励id列表" ,
`send_type` int COMMENT "发放方式[1:自动发放,2:手动发放]" ,
`send_status` int COMMENT "发放状态[1:待发放,2:发放中,3:已发放,4:发放失败]" ,
`sent_time` string COMMENT "发放时间" ,
`source_type` int COMMENT "来源类型 [1: 邀请任务 2: 普通任务]" ,
`source_id` bigint COMMENT "来源id" ,
`remark` string COMMENT "备注" ,
`features` string COMMENT "扩展字段" ,
`feature_version` int COMMENT "扩展字段版本号" ,
`deleted` bigint COMMENT "是否删除[否:0 是:记录id]" ,
`created_by` string COMMENT "创建者" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新者" ,
`updated_time` string COMMENT "更新时间" )
comment '活动会员奖励'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_activity_member_reward_di' 