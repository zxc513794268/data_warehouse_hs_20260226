create external table  sahm_dwd.dwd_sa_chn_msg_sms_send_record_di ( 
`id` int COMMENT "id" ,
`source` string COMMENT "系统来源" ,
`msg_type` int COMMENT "短信类型[1:系统通知,2:营销短信,3:验证码]" ,
`relate_id` bigint COMMENT "相关ID" ,
`member_id` bigint COMMENT "用户ID" ,
`country_code` string COMMENT "格式化的国际电话区号 [0086, 0852]" ,
`mobile` string COMMENT "手机号" ,
`content` string COMMENT "短信内容" ,
`paid_count` int COMMENT "运营商计费数量 70-67-67 OR 160-153-153" ,
`priority` int COMMENT "发送优先级[1:默认低级,2:中级,3:高级]" ,
`send_type` int COMMENT "发送方式[1:同步,2:异步]" ,
`send_status` int COMMENT "发送状态[0:提交失败; 1:提交成功; 2:发送成功; 3:初始化; 4:发送失败]" ,
`mobile_type` int COMMENT "号码类型，目前无用[1:移动; 2:联通; 3:电信; -1其他]" ,
`is_retry` int COMMENT "是否失败重发[0:不需要; 1:需要]" ,
`retry_delay` int COMMENT "延时时间分" ,
`retry_count` int COMMENT "已重发次数" ,
`gateway` int COMMENT "短信网关标识  [10:BAB; 20:Deewan; 40:Plivo; 70:阅信; 90:梦网]" ,
`gateway_msg_id` string COMMENT "第三方返回短信ID" ,
`gateway_result` string COMMENT "第三方返回状态" ,
`created_date` string COMMENT "创建时间" ,
`send_date` string COMMENT "发送时间" ,
`member_type` int COMMENT "用户类型: 1.会员, 4.admin管理员, 5.非系统用户手机号, 6.非系统用户" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" ,
`updated_date` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '短信发送表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_chn_msg_sms_send_record_di' 