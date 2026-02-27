create external table  sahm_dwd.dwd_sa_mkt_gift_send_record_di ( 
`id` bigint COMMENT "业务自增ID" ,
`source_type` bigint COMMENT "礼品发放来源类型[1:邀请任务]" ,
`source_id` bigint COMMENT "发放来源业务id" ,
`activity_id` bigint COMMENT "活动id" ,
`member_id` bigint COMMENT "用户ID" ,
`coupon_template_id` bigint COMMENT "奖励模板ID" ,
`send_status` int COMMENT "发放状态[1:待发放,2:发放中,3:发放成功,4:发放失败]" ,
`sent_time` string COMMENT "发放时间" ,
`member_coupon_id` bigint COMMENT "关联用户卡券表的id" ,
`features` string COMMENT "扩展字段" ,
`features_version` bigint COMMENT "扩展字段版本号" ,
`remark` string COMMENT "备注" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '礼品发放明细表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sa_mkt_gift_send_record_di' 