create external table  sahm_dwd.dwd_pty_member_push_token_di ( 
`id` int COMMENT "id" ,
`member_id` int COMMENT "用户ID" ,
`imei` string COMMENT "设备码" ,
`push_third_type` int COMMENT "第三方平台[1:iOS-APNs; 2.Android-谷歌Firebase; 8:Android-Huawei]" ,
`send_key` string COMMENT "发送key" ,
`send_key_status` int COMMENT "发送令牌状态[0:无效，1:有效]" ,
`device_push_disabled` int COMMENT "是否关闭系统通知[0:关闭，1:打开]" ,
`member_login` int COMMENT "用户是否登录[0:未登录，1:登录]" ,
`sell_client` int COMMENT "销售客户端" ,
`app_type` int COMMENT "客户端类型" ,
`app_version` string COMMENT "客户端版本" ,
`lang` string COMMENT "app语言参数设置[en_US: 英语; ar_SA: 阿拉伯语]" ,
`status` int COMMENT "记录是否有效[0:无效，1:有效]" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "更新时间" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户推送Token'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_pty_member_push_token_di' 