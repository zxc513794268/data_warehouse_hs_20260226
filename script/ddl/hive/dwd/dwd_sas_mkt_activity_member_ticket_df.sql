create external table  sahm_dwd.dwd_sas_mkt_activity_member_ticket_df ( 
`id` bigint COMMENT "id" ,
`activity_id` bigint COMMENT "活动id" ,
`member_id` bigint COMMENT "会员id" ,
`ticket_no` bigint COMMENT "奖券编号" ,
`ticket_type` int COMMENT "奖券类型[1:25年国庆-每周抽奖,2:25年国庆-汽车开奖]" ,
`source_type` int COMMENT "来源类型[1:卡券兑换,2:常规任务发放,3:邀请活动发放]" ,
`source_id` bigint COMMENT "来源ID" ,
`status` int COMMENT "奖券状态:[1:待抽奖,2:已抽奖,3:券无效]" ,
`draw_batch_no` string COMMENT "开奖批次号" ,
`prize_status` int COMMENT "中奖状态[0:未开奖,1:未中奖,2:已中奖]" ,
`prize_time` string COMMENT "开奖时间" ,
`prize_level` int COMMENT "奖级" ,
`reward_status` int COMMENT "发奖状态[0:没奖励,1:未发放,2:已发放]" ,
`reward_time` string COMMENT "发奖时间" ,
`remark` string COMMENT "备注信息" ,
`features` string COMMENT "扩展字段" ,
`feature_version` bigint COMMENT "扩展字段版本号" ,
`created_by` string COMMENT "创建者" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新者" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户奖券表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_mkt_activity_member_ticket_df' 