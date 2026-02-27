create external table  sahm_dwd.dwd_sa_chn_message_receipt_di ( 
`id` bigint COMMENT "主键" ,
`third_type` int COMMENT "第三方平台[1:APNs,2:Firebase,3:阅信,4:AWS,5:梦网,6:Bab,7:Plivo,8:Huawei,9:Deewan]" ,
`member_id` int COMMENT "被发送的客户ID" ,
`biz_type` int COMMENT "业务类型" ,
`biz_id` bigint COMMENT "发送计划id或事件id" ,
`receipt_status` int COMMENT "回执状态[1:送达,2:打开,3:点击,4:无效目标,5:关闭通知&退信,6:超出限额,7:垃圾举报,8:取消订阅,9:未触达]" ,
`external_status` int COMMENT "第三方回执状态" ,
`remark` string COMMENT "备注" ,
`receipt_date` string COMMENT "回执时间" ,
`created_date` string COMMENT "创建时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '消息回执日志表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sa_chn_message_receipt_di' 