create external table  sahm_dwd.dwd_sas_pty_member_device_df ( 
`id` int COMMENT "主键" ,
`member_id` int COMMENT "会员id" ,
`device_name` string COMMENT "设备名称" ,
`device_type` string COMMENT "设备型号" ,
`device_no` string COMMENT "设备码" ,
`last_login_time` string COMMENT "最后登录时间" ,
`sell_client` int COMMENT "客户端类型(win,mac,iOS,android等)" ,
`app_type` int COMMENT "绑定时客户端安装包类型" ,
`app_version` string COMMENT "绑定时候的客户端版本" ,
`status` int COMMENT "状态[0:无效，1:有效]" ,
`features` string COMMENT "扩展字段" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户认证设备表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pty_member_device_df' 