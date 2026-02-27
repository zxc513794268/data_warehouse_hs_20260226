create external table  sahm_dwd.dwd_sas_agt_account_apply_df ( 
`id` bigint COMMENT "id[pk]" ,
`member_id` bigint COMMENT "用户ID" ,
`hs_no` string COMMENT "华盛号" ,
`open_type` int COMMENT "开户类型,0-开户申请 1-补开沙股 2-补开美股" ,
`source` string COMMENT "开户申请来源 0-线上开户 1-线下开户" ,
`version` int COMMENT "开户申请版本，版本-0 新版本-1" ,
`apply_time` string COMMENT "申请时间" ,
`opened_time` string COMMENT "开户时间" ,
`fill_step` int COMMENT "当前开户步骤" ,
`task_step` string COMMENT "当前任务步骤(任务流)" ,
`auto_audit` int COMMENT "是否执行自动审核" ,
`status` int COMMENT "开户状态 [0:作废,1:暂存,2:申请中,3:审核通过,4:开通成功,5:审核退回]" ,
`audit_status` int COMMENT "审批状态 [冗余工作流信息表当前步骤]" ,
`rejected_reason` string COMMENT "审核驳回原因" ,
`sell_client` int COMMENT "开户客户端" ,
`sell_channel` int COMMENT "开户渠道" ,
`register_channel` int COMMENT "注册渠道" ,
`attribution_channel` int COMMENT "预归因渠道" ,
`ip` string COMMENT "用戶開戶ip地址" ,
`cra_edd_init_level` int COMMENT "CRA&EDD 最初评分等级" ,
`cra_edd_finally_level` int COMMENT "CRA&EDD 最终评分等级" ,
`opened_market` bigint COMMENT "已开通市场（flagBit）" ,
`market_open_result` string COMMENT "各位市场开通结果，JSON格式，如{“市场”:{result:-1(-1为开通失败，0为开通中，1为开通成功),errorMessage:message}}" ,
`features` string COMMENT "拓展字段" ,
`features_version` int COMMENT "拓展字段版本" ,
`flag_bit` bigint COMMENT "Flag bit 字段" ,
`flag_version` int COMMENT "修改flag bit 次数 " ,
`remark` string COMMENT "备注" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" ,
`iam_status` int COMMENT "0:未iam认证 1:TCC服务异常（可跳过TCC验证） 2:TCC服务异常（不可跳过TCC验证）3.数据空缺 4:数据完整，但是信息无效 10:数据正常" ,
`fill_info_version` int COMMENT "填写资料版本" ,
`fill_step_record` bigint COMMENT "开户资料步骤记录,按位进行记录" ,
`customer_type` int COMMENT "用户类型[1:个人用户，2:企业用户]" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '开户申请表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_account_apply_df' 