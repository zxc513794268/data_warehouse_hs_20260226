create external table  sahm_dwd.dwd_sa_mkt_sms_auth_code_di ( 
`id` int COMMENT "id" ,
`member_id` int COMMENT "用户ID" ,
`auth_type` int COMMENT "验证码类型" ,
`country_code` string COMMENT "格式化的国际电话区号 ['0086', '0852']" ,
`mobile` string COMMENT "手机号" ,
`device_identifier` string COMMENT "验证设备唯一标识 手机号 OR 邮箱号" ,
`content` string COMMENT "短信内容" ,
`auth_code` string COMMENT "验证码" ,
`use_status` int COMMENT "验证使用状态[1:未使用,2:已校验,3:已使用]" ,
`created_date` string COMMENT "创建时间" ,
`expire_date` string COMMENT "失效时间" ,
`imei` string COMMENT "手机序列号" ,
`client_ip` string COMMENT "用户ip地址" ,
`verify_count` int COMMENT "验证次数" ,
`updated_date` string COMMENT "更新时间" ,
`member_type` int COMMENT "用户类型: 1.会员, 4.admin管理员, 5.非系统用户手机号, 6.非系统用户" ,
`auth_way` int COMMENT "验证方式:[0:手机验证码 1:邮箱验证码]" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_sms_auth_code_di' 