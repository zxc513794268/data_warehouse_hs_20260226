create external table  sahm_dwd.dwd_sas_chn_merchant_df ( 
`id` bigint COMMENT "PK ID，用作商户号，6001起步" ,
`name` string COMMENT "商户名称" ,
`phone` string COMMENT "不做特别校验，基础校验[数字空格-]，长度限制30，脱敏" ,
`email` string COMMENT "按邮箱格式校验，脱敏" ,
`kol_inviter_id` bigint COMMENT "KOL 邀请人ID，即商户ID，0-没有邀请人" ,
`channel_org_id` bigint COMMENT "所属渠道层级结构ID，用于渠道关联范围限制，最高层级ID是5" ,
`rule_type` int COMMENT "商户使用的结算规则 [0:多选(CPA&CPS),1:CPA,2:CPS] 旧版字段将废弃" ,
`account_manager` string COMMENT "客户经理，存 admin 账号" ,
`settlement_type` int COMMENT "结算类型 [0:未知,1:系统结算,2:非系统结算]" ,
`paid_category` int COMMENT "规则变更时更新，结算模式一级分类 [0:未知,1:CPA Fee,2:CPA Level Fee,3:CPS Fee,4:Fixed Fee,5:Service Fee,9:Other Fee]" ,
`paid_mode` int COMMENT "规则变更时更新，结算模式二级分类 [0:未知,11:CPA_Asset,12:CPA_AccOpen,13:CPA_Signup,14:CPI,15:CPC,16:CPM,21:CPA_Asset_Level,22:Start-Up + CPA_Asset_Level,23:Guaranteed + CPA_Asset_Level,31:CPS,32:CPS + CPA_Asset,41:Fixed_Post,42:Fixed_Month,43:Fixed_Year,51:Ads Fee,52:ASO Fee,91:Referral]" ,
`status` int COMMENT "状态[0:草稿-必要条件未满足,1:正常,2:冻结]" ,
`deleted` int COMMENT "软删除[0:未删除,1:已删除]" ,
`remark` string COMMENT "备注信息" ,
`created_by` string COMMENT "created by which account" ,
`created_time` string COMMENT "created time" ,
`updated_by` string COMMENT "updated by which account" ,
`updated_time` string COMMENT "updated time" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '商户基本信息'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_chn_merchant_df' 