create external table  sahm_dwd.dwd_sas_agt_member_stock_deposit_df ( 
`id` bigint COMMENT "" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`market` int COMMENT "类型[1沙股，2美股]" ,
`settlement_type` int COMMENT "交收方式[0:FOP,1:DVP]" ,
`member_id` int COMMENT "用户id" ,
`fund_account` string COMMENT "资金帐号" ,
`asset_account` string COMMENT "证券账号" ,
`counterpart_account` string COMMENT "用户在对手方的帐号" ,
`counterpart_name` string COMMENT "用户在对手放的帐号名称" ,
`counterpart_broker_id` int COMMENT "对手卷商id" ,
`counterpart_settlement_code` string COMMENT "中央结算编码/DTC编码" ,
`counterpart_broker_name` string COMMENT "对手名字" ,
`counterpart_broker_contact` string COMMENT "对手联系人" ,
`counterpart_broker_telephone` string COMMENT "对手联系电话" ,
`counterpart_broker_email` string COMMENT "对手邮箱" ,
`stock_account` string COMMENT "股票帐号" ,
`business_date` string COMMENT "完成转入营业日" ,
`value_date` string COMMENT "预计执行转入操作的时间" ,
`node_code` string COMMENT "任务当前流程" ,
`features` string COMMENT "次要字段" ,
`features_version` int COMMENT "features版本" ,
`status` int COMMENT "状态[0待处理，1处理中，2已处理，3已撤回，4已驳回，5部成]" ,
`sell_channel` int COMMENT "渠道" ,
`sell_client` int COMMENT "申请客户端" ,
`end_time` string COMMENT "结束时间" ,
`end_by` string COMMENT "结束者" ,
`remark` string COMMENT "备注" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建时间" ,
`updated_by` string COMMENT "修改人" ,
`updated_date` string COMMENT "修改时间" ,
`source` bigint COMMENT "来源[0:正常发起,1:Edaa发起,2:Murabaha发起]" ,
`source_id` string COMMENT "来源Id" ,
`settlement_date` string COMMENT "转股交收日期" ,
`next_trade_date` string COMMENT "发送edaa下一个交易日" ,
`flag_bit` int COMMENT "状态位标识[flag_bit[第1位：是否发送sahm消息，第2位：是否发送T+3消息，第3位:是否发送T+7消息]" ,
`version` bigint COMMENT "版本[0:旧版,1:新版]" ,
`edaa_status` int COMMENT "Edaa状态[0:待发起,1:已发起,2:发起被拒绝,3:对方发起未响应,4:对手发起已响应,5:不匹配,6:已匹配,7:全部已交收,8:部分交收,9:转股执行中,10:暂停未响应,11:已暂停,12:取消待响应,13:取消响应钟,14:已取消,15:全部转股完成,16:部分转股完成,17:到期未执行,18:到期未交收,19:到期未匹配]" ,
`expiration_date` string COMMENT "过期日期" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '股票转入表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_member_stock_deposit_df' 