create external table  sahm_dwd.dwd_sas_pty_member_ext_df ( 
`id` int COMMENT "主键" ,
`member_id` int COMMENT "用户ID" ,
`invited_code` string COMMENT "注册使用的邀请码" ,
`third_type` int COMMENT "第三方类型（废弃）" ,
`third_uid` string COMMENT "第三方账号ID（废弃）" ,
`third_ext` string COMMENT "第三方来源注册用户的扩展信息存放字段（废弃）" ,
`cs_staff` string COMMENT "专属客服人员（废弃）" ,
`third_channel_type` int COMMENT "第三方广告渠道类型 [1、growingIo]（废弃）" ,
`third_channel_id` string COMMENT "第三方广告渠道ID（废弃）" ,
`activity_id` int COMMENT "标识用户是来自哪个活动过来的用户，具体参考活动定义表（activity_define）" ,
`last_change_login_pwd_date` string COMMENT "最近修改登录密码时间" ,
`last_plat_login_time` string COMMENT "最后一次平台登录时间" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "更新时间" ,
`ext_features` string COMMENT "扩展字段" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pty_member_ext_df' 