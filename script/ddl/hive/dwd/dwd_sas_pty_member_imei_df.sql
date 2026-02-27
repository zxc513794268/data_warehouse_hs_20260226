create external table  sahm_dwd.dwd_sas_pty_member_imei_df ( 
`id` int COMMENT "id" ,
`member_id` int COMMENT "用户ＩＤ" ,
`account` string COMMENT "账号" ,
`imei` string COMMENT "设备码" ,
`send_key` string COMMENT "发送key" ,
`send_key_valid` int COMMENT "sendKey是否有效" ,
`push_third_type` int COMMENT " 1: 信鸽  2：华为  3：小米" ,
`sell_client` int COMMENT "销售客户端" ,
`sell_channel` int COMMENT "渠道号" ,
`app_type` int COMMENT "客户端类型" ,
`app_version` string COMMENT "客户端版本" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "更新时间" ,
`flag_bit` int COMMENT "扩展位" ,
`flag_version` int COMMENT "扩展位版本" ,
`features` string COMMENT "扩展字段" ,
`features_version` int COMMENT "扩展字段版本" ,
`lang` string COMMENT "app语言参数设置[zh_CN：简体；zh_HK：繁体；en_US：英语]" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '会员与机器关系'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pty_member_imei_df' 