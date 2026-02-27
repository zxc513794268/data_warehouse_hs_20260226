create external table  sahm_dwd.dwd_agt_member_fee_log_df ( 
`id` int COMMENT "" ,
`fee_currency` string  COMMENT "币种",
`EXCHANGE_TYPE` string  COMMENT "市场",
`batch_no` string COMMENT "批次号,如果多个资金号同是修改 则同一批次" ,
`member_id` int COMMENT "客户id" ,
`market_type` string COMMENT "市场类型" ,
`fund_account` string COMMENT "资金号" ,
`fee_code` string COMMENT "费用串id" ,
`fee_type` int COMMENT "费用类型[1:佣金;2:平台费;]" ,
`asset_type` int COMMENT "资产类型[1:股票;2:期权;255:所有资产类型]" ,
`prev_fee_strategy` int COMMENT "上一个费用策略" ,
`fee_strategy` int COMMENT "费用策略[1:固定费用策略;2:阶梯费用策略]" ,
`effective_date` string COMMENT "生效日期 yyyy-MM-dd,评估时间 只有真实生效后 时间才准确" ,
`expiration_date` string COMMENT "过期日期 yyyy-MM-dd" ,
`features` string COMMENT "features" ,
`features_version` int COMMENT "features版本" ,
`status` int COMMENT "[0:待生效;1:生效中;2:已失效;3:已取消]" ,
`last_changed_count` int COMMENT "指定费用类型变更最新变更次数" ,
`sell_channel` int COMMENT "客户市场渠道" ,
`sell_client` int COMMENT "请求来源" ,
`apply_source` int COMMENT "[0:Fee Strategy Change;1:Activity;2:Attribution change]" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建日期" ,
`updated_by` string COMMENT "更新人" ,
`update_date` string COMMENT "更新日期" ,
`flag_bit` int COMMENT "[bit0:修改费用方案;]" ,
`flag_version` int COMMENT "flagBit版本" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '客户费用变更日志表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_agt_member_fee_log_df' 