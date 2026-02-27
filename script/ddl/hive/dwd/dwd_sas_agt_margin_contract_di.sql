create external table  sahm_dwd.dwd_sas_agt_margin_contract_di ( 
`id` bigint COMMENT "主键ID" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`CURRENCY` string  COMMENT "币种",
`account_owner_id` bigint COMMENT "客户id" ,
`base_money_account_id` bigint COMMENT "资金账户id" ,
`asset_account_id` bigint COMMENT "证券账号id" ,
`margin_type` int COMMENT "融资类型 FREE_MARGIN = 1;MURABAHA_MARGIN = 2; FREE_MARGIN_TRADING = 3;" ,
`margin_status` int COMMENT "融资状态 正常、履约中 ACTIVE(1),关闭(未解约) RESCIND_APPLY(2),关闭(解约成功) RESCIND_SUCCESS(3),冻结 FROZEN(4),过期OVERDUE(5)" ,
`money_type` int COMMENT "币种" ,
`margin_trade_limit` decimal(32,9) COMMENT "融资交易额度" ,
`exempt_commission_flag` int COMMENT "免佣标记 仅佣金" ,
`pay_type` int COMMENT "付款方式" ,
`fee_amount` decimal(32,9) COMMENT "费用" ,
`vat_fee_amount` decimal(32,9) COMMENT "vat费用" ,
`stock_margin_amount` decimal(32,9) COMMENT "股票融资额度" ,
`cash_margin_amount` decimal(32,9) COMMENT "现金融资额度" ,
`margin_start_date` int COMMENT "合约开始日期" ,
`margin_end_date` int COMMENT "合约结束日期" ,
`margin_rescind_date` string COMMENT "合约解除日期" ,
`next_deduct_fee_date` int COMMENT "下个扣费日" ,
`create_time_utc` string COMMENT "创建时间" ,
`update_time_utc` string COMMENT "修改时间" ,
`delete_flag` int COMMENT "删除标识" ,
`fee_paid` decimal(32,9) COMMENT "费用累计已付" ,
`vat_fee_paid` decimal(32,9) COMMENT "vat累计已付" ,
`total_accrual_amount` decimal(32,9) COMMENT "总计提金额" ,
`bank_code` string COMMENT "银行编码" ,
`bank_account` string COMMENT "银行账户" ,
`natural_start_time` string COMMENT "生效自然时间 （首次变为正常状态）" ,
`natural_end_time` string COMMENT "关闭自然时间 (合约变为关闭状态)" ,
`trade_start_date` int COMMENT "生效交易日 (首次变为正常状态)" ,
`trade_end_date` int COMMENT "关闭交易日 (合约变为关闭状态)" ,
`close_reason_desc` string COMMENT "关闭原因描述" ,
`mura_management_fee` decimal(32,9) COMMENT " murabaha manage 费用" ,
`mura_management_fee_vat` decimal(32,9) COMMENT "murabaha manage vat 费用" ,
`mura_profit_interest_fee` decimal(32,9) COMMENT "murabaha profit interest 费用" ,
`mura_profit_interest_fee_vat` decimal(32,9) COMMENT "murabaha profit interest vat 费用" ,
`mura_type` int COMMENT "murabaha 借券额度/借券" ,
`mura_original_stock_code` string COMMENT "murabaha 原始股票代码" ,
`mura_max_allow_price` decimal(32,9) COMMENT "murabaha 客户愿意接受的最高价格" ,
`facade_margin_flag` int COMMENT "伪融资标志：0 关闭；1开启" ,
`close_reason_code` string COMMENT "关闭原因编码" ,
`rollback_task_flag` int COMMENT "启用合约回滚任务标记" ,
`special_margin_account_flag` int COMMENT "是否孖展业务专用资金账户标记：0是（默认）；1 否" ,
`margin_start_trade_date` int COMMENT "margin_start_date对应的系统交易日" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '融资合约表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_margin_contract_di' 