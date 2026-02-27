create external table  sahm_dwd.dwd_sas_pty_adviser_di ( 
`id` int COMMENT "ID" ,
`user_id` int COMMENT "用户表id" ,
`adviser_account` string COMMENT "经纪人账号" ,
`adviser_name` string COMMENT "经纪人姓名" ,
`status` int COMMENT "状态" ,
`hk_adviser_bonus_id` int COMMENT "" ,
`us_adviser_bonus_id` int COMMENT "" ,
`cn_adviser_bonus_id` int COMMENT "" ,
`notes` string COMMENT "备注" ,
`flag_bit` int COMMENT "位移标记" ,
`features` string COMMENT "扩展son数据结构" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "修改时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '经纪人（顾问）表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pty_adviser_di' 