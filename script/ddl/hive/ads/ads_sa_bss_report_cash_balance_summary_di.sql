CREATE EXTERNAL TABLE `sahm_ads.ads_sa_bss_report_cash_balance_summary_di`(
`agent` string COMMENT '经纪人', 
`report_date` int COMMENT '报表日期', 
`account_owner_id` bigint COMMENT '客户ID', 
`account_owner_code` string COMMENT '客户编号', 
`account_asset_id` bigint COMMENT '资产ID', 
`account_asset_code` string COMMENT '资产编号', 
`base_money_account_id` bigint COMMENT '资金号', 
`org_flag` string COMMENT '客户类别', 
`main_flag` string COMMENT '主副标志', 
`asset_status` string COMMENT '客户资金账号状态', 
`account_owner_name` string COMMENT '客户名', 
`english_name` string COMMENT '英文名', 
`chinese_name` string COMMENT '中文名', 
`account_category` string COMMENT '客户类别', 
`money_type` string COMMENT '币种:sar,usd,hkd', 
`currency_code_value` string COMMENT '币种:32,4,2', 
`available_balance` decimal(32,9) COMMENT '已交收金额', 
`settle_t1_amount` decimal(32,9) COMMENT 'T+1结余', 
`settle_t2_amount` decimal(32,9) COMMENT 'T+2结余', 
`settle_tn_amount` decimal(32,9) COMMENT 'T+N结余', 
`net_balance` decimal(32,9) COMMENT '账面余额=可用余额+冻结金额', 
`payable` decimal(32,9) COMMENT '利息', 
`receivable` decimal(32,9) COMMENT '罚息', 
`unclear_cheque` decimal(32,9) COMMENT '冻结支票金额', 
`frozen_fund` decimal(32,9) COMMENT '在途冻结金额，除了交易冻结', 
`credit_limit` decimal(32,9) COMMENT '交易额度、透支额度', 
`market_value` decimal(32,9) COMMENT '证券市值', 
`long_market_value` decimal(32,9) COMMENT '多头持仓证券市值', 
`short_market_value` decimal(32,9) COMMENT '卖空持仓市值', 
`fund_market_value` decimal(32,9) COMMENT '基金持仓市值', 
`bond_market_value` decimal(32,9) COMMENT '债券持仓市值', 
`net_equity` decimal(32,9) COMMENT '净值资产 = 账面余额 + 证券持仓市值（包卖空）', 
`margin_value` decimal(32,9) COMMENT '股票的证券市值（不包空头）*抵押率。', 
`features` string COMMENT '辅助信息', 
`margin_call` decimal(32,9) COMMENT '追保金额', 
`margin_call_penalty` decimal(32,9) COMMENT '含罚息追保', 
`margin_limit` decimal(32,9) COMMENT '信用额度，margin额度', 
`short_sell_receivable` decimal(32,9) COMMENT '卖空罚息', 
`net_asset_value_int` decimal(32,9) COMMENT '净资产值', 
`margin_call_unify` decimal(32,9) COMMENT '统一追保金额', 
`margin_call_penalty_unify` decimal(32,9) COMMENT '统一追保金额含罚息', 
`otc_fund_ratio` decimal(32,9) COMMENT '风控比率中场外基金计算调节系数', 
`created_by` string COMMENT '创建人', 
`updated_by` string COMMENT '更新人', 
`created_time` timestamp COMMENT '创建时间', 
`updated_time` timestamp COMMENT '更新时间')
COMMENT 'bss-4号报表，现金余额汇总报表，展示每个客户的所有币种的信息，只看钱，不分市场'
PARTITIONED BY ( 
  `ds` string)
ROW FORMAT SERDE 
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
STORED AS INPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
OUTPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_cash_balance_summary_di'


