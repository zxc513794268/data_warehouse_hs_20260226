create external table  sahm_dwd.dwd_sas_chn_merchant_member_df ( 
`id` bigint COMMENT "PK" ,
`merchant_id` bigint COMMENT "MerchantID" ,
`channel_id` bigint COMMENT "ChannelID" ,
`member_id` bigint COMMENT "MemberID" ,
`rule_type` int COMMENT "渠道结算规则类型 [1:CPA,2:CPS,3:CPS_LOCK]" ,
`rule_id` bigint COMMENT "规则ID，默认0 代表没有关联，CPS LOCK 模式需要使用" ,
`status` int COMMENT "状态 [1:正常,2:转出]" ,
`stage` int COMMENT "阶段 [1:注册,2:开户,3:入金]" ,
`progress` int COMMENT "流程进展 [1:注册,2:开户,3:入金]" ,
`reg_time` string COMMENT "注册时间" ,
`open_account_time` string COMMENT "开户时间" ,
`first_deposit_time` string COMMENT "首入资产时间" ,
`first_trade_time` string COMMENT "冗余参考字段 - 用户首交易时间（第一次成交）" ,
`qualified` int COMMENT "是否达标" ,
`qualified_time` string COMMENT "达标判定时间" ,
`settled_status` int COMMENT "结算状态 [1:未达标,2:待结算,3:已结算]" ,
`settled_time` string COMMENT "结算时间" ,
`locked_status` int COMMENT "CPS 锁定关系状态 [1:待锁定,2:锁定中,3:已失效,3:已结束]" ,
`locked_time` string COMMENT "确认锁定的时间" ,
`start_date` string COMMENT "CPS 模式，关系有效期-起始日（自然日，首入资当天算起）" ,
`end_date` string COMMENT "CPS 模式，关系有效期-结束日（自然日）" ,
`deleted` int COMMENT "软删除" ,
`features` string COMMENT "额外信息" ,
`features_version` int COMMENT "乐观锁" ,
`created_by` string COMMENT "created by which account" ,
`created_time` string COMMENT "created time" ,
`updated_by` string COMMENT "updated by which account" ,
`updated_time` string COMMENT "updated time" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '商户关联用户表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_chn_merchant_member_df' 