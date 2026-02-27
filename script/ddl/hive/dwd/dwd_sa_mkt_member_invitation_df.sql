create external table  sahm_dwd.dwd_sa_mkt_member_invitation_df ( 
`id` bigint COMMENT "业务自增Id" ,
`member_id` bigint COMMENT "受邀用户Id" ,
`inviter_member_id` bigint COMMENT "邀请人用户ID" ,
`inviter_code` string COMMENT "邀请人的码" ,
`source_type` int COMMENT "来源类型[1:链接邀请码,2:手填邀请码,3:顺延邀请关系]" ,
`invited_node` int COMMENT "受邀节点[1:注册,2:开户,3:转入资产]" ,
`activity_id` bigint COMMENT "活动id" ,
`activity_channel` bigint COMMENT "活动渠道号" ,
`invite_biz_type` int COMMENT "邀请业务类型[1:普通邀请业务]" ,
`sell_client` int COMMENT "客户端类型" ,
`flag_bit` bigint COMMENT "位运算符标识" ,
`status` int COMMENT "状态[0:待确认,1:已确认]" ,
`deleted` int COMMENT "作废[0:有效,1:作废]" ,
`remark` string COMMENT "备注" ,
`features` string COMMENT "扩展字段" ,
`features_version` bigint COMMENT "扩展字段版本号" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '邀请记录'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_member_invitation_df' 