create external table  sahm_dwd.dwd_sas_agt_member_money_exchange_di ( 
`id` int COMMENT "" ,
`member_id` int COMMENT "会员id" ,
`fund_account` string COMMENT "资金帐号" ,
`currency` string COMMENT "源币种[SAR:里亚尔, USD:美元]" ,
`amount` decimal(32,9) COMMENT "源币种金额" ,
`target_fund_account` string COMMENT "目标资金账号" ,
`target_currency` string COMMENT "目标币种[SAR:里亚尔, USD:美元]" ,
`target_amount` decimal(32,9) COMMENT "目标币种金额" ,
`apply_rate` decimal(32,9) COMMENT "申请时汇率" ,
`real_amount` decimal(32,9) COMMENT "实际目标币种金额" ,
`real_rate` decimal(32,9) COMMENT "实际兑换汇率" ,
`exchange_time` string COMMENT "实际兑换时间" ,
`remark` string COMMENT "备注" ,
`sell_client` int COMMENT "客户端" ,
`sell_channel` bigint COMMENT "来源渠道" ,
`status` int COMMENT "状态[0待处理，1处理中，2已处理，3已驳回，4已撤销,5已处理待到账]" ,
`cert` string COMMENT "申请凭证" ,
`exchange_type` int COMMENT "换汇方式[0:线上换汇;1,线下换汇]" ,
`exchange_bank_rate` decimal(32,9) COMMENT "银行换汇汇率（线上换汇才有值）" ,
`exchange_bank_type` string COMMENT "源币种换汇银行类型[ANB:Arab National Bank]" ,
`target_bank_type` string COMMENT "目标币种换汇银行类型[ANB:Arab National Bank]" ,
`online_exchange_time` string COMMENT "在线换汇时间" ,
`real_rate_markup` decimal(32,9) COMMENT "实际汇率的markup" ,
`remittance_info_id` int COMMENT "银行订单id" ,
`broker_bank_account` string COMMENT "源币种公司银行账号" ,
`target_broker_bank_account` string COMMENT "目标币种公司银行账号" ,
`bss_exchange_id` int COMMENT "BSS换汇id" ,
`business_date` string COMMENT "营业日" ,
`apply_source` int COMMENT "[1:普通换汇,2:Applepay入金换汇]" ,
`source_id` string COMMENT "外部订单编号,与apply_source唯一确认一笔交易" ,
`features` string COMMENT "拓展字段" ,
`flag_bit` bigint COMMENT "flagBit[bit0:在线换汇,bit1:在线换汇成功,bit2:超过单日限额,bit3:实时处理时间段,bit4:源虚增标记,6:目标虚增标记]" ,
`flag_version` int COMMENT "flagVersion" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建时间" ,
`updated_by` string COMMENT "修改人" ,
`updated_date` string COMMENT "修改时间" ,
`node_code` string COMMENT "transferInfo节点代码" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '币种兑换记录表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_member_money_exchange_di' 