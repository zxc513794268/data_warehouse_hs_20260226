create external table  sahm_dwd.dwd_sas_pty_member_df ( 
`id` int COMMENT "id" ,
`hs_no` string COMMENT "华盛号" ,
`country_code` string COMMENT "国籍地区3位码 获取其他信息" ,
`mobile` string COMMENT "手机号" ,
`register_way` int COMMENT "注册类型[0手机注册，1邮箱注册]" ,
`email` string COMMENT "邮箱" ,
`password` string COMMENT "登录密码" ,
`nick_name` string COMMENT "昵称" ,
`trade_permission` int COMMENT "交易权限 [1港股、2美股、3 A股、4 沙特]" ,
`avatar_path` string COMMENT "个人头像路径" ,
`status` int COMMENT "状态[0无效, 1有效]" ,
`locked_expire_time` string COMMENT "帐号锁定截至时间" ,
`locked` int COMMENT "是否锁定[0:未锁定，1:已锁定]" ,
`sell_client` int COMMENT "客户端类型，具体参考字典" ,
`sell_channel` int COMMENT "渠道号" ,
`features` string COMMENT "扩展字段" ,
`features_version` int COMMENT "扩展字段版本号" ,
`flag_bit` decimal(32,9) COMMENT "次要状态合并字段[18:靓号]" ,
`flag_version` int COMMENT "次要状态版本号" ,
`created_date` string COMMENT "注册时间" ,
`updated_date` string COMMENT "更新时间" ,
`member_type` int COMMENT "用户类型 [0:普通用户 1:企业用户]" ,
`salt` string COMMENT "密码盐" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pty_member_df' 