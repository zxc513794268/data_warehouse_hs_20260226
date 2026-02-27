create external table  sahm_dwd.dwd_sa_mkt_member_invited_record_df ( 
`id` bigint COMMENT "主键ID" ,
`member_id` bigint COMMENT "用户ID" ,
`invited_biz` int COMMENT "邀请业务 [1: 注册, 2: 开户,3:入金,4:备用,5:登录点下载]" ,
`invited_time` string COMMENT "邀请时间" ,
`code_type` int COMMENT "邀请码类型 [1: 渠道码, 2:邀请码]" ,
`code` string COMMENT "渠道码/邀请码/各种码" ,
`code_channel` bigint COMMENT "邀请码对应的渠道号" ,
`deleted` int COMMENT "是否作废删除 0: false, 1: true，default 0" ,
`remark` string COMMENT "备注信息，创建备注，删除备注" ,
`sell_client` int COMMENT "触发的环境信息 - 客户端" ,
`sell_channel` bigint COMMENT "触发的环境信息 - 渠道号" ,
`features` string COMMENT "扩展信息，存邀请人ID，开户申请ID 之类的" ,
`features_version` int COMMENT "乐观锁版本号" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" ,
`invited_biz_market` int COMMENT "邀请业务的市场[1:不区分市场,2:沙股市场,3:美股市场]" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户被邀请信息记录(受邀记录)'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_member_invited_record_df' 