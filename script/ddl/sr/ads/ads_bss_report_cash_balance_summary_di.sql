CREATE TABLE IF NOT EXISTS sahm_ads.ads_bss_report_cash_balance_summary_di (
  report_date date NULL COMMENT "报表日期",
  agent varchar(16) NULL COMMENT "经纪人",
  account_owner_id bigint(20) NULL COMMENT "客户ID",
  account_owner_code varchar(16) NULL COMMENT "客户编号",
  account_asset_id bigint(20) NULL COMMENT "资产ID",
  account_asset_code varchar(16) NULL COMMENT "资产编号",
  base_money_account_id bigint(20) NULL COMMENT "资金号",
  org_flag varchar(10) NULL COMMENT "客户类别",
  main_flag varchar(10) NULL COMMENT "主副标志：Y-主 N-非主",
  asset_status varchar(10) NULL COMMENT "客户资金账号状态",
  account_owner_name varchar(512) NULL COMMENT "客户名",
  english_name varchar(512) NULL COMMENT "英文名",
  chinese_name varchar(512) NULL COMMENT "中文名",
  account_category varchar(10) NULL COMMENT "账户类别: C-CASH M-margin",
  Product varchar(10) COMMENT  '沙特合约产品类型：FREE_MARGIN = 1;MURABAHA_MARGIN = 2; FREE_MARGIN_TRADING = 3',
  money_type varchar(10) NULL COMMENT "币种：USD,HKD,SGD,MYR",
  currency_code_value int NULL COMMENT "币种：2,4,32",
  available_balance decimal(32,9) NULL COMMENT "已交收金额",
  settle_t1_amount decimal(32,9) NULL COMMENT "T+1结余",
  settle_t2_amount decimal(32,9) NULL COMMENT "T+2结余",
  settle_tn_amount decimal(32,9) NULL COMMENT "T+N结余",
  net_balance decimal(32,9) NULL COMMENT "账面余额=可用余额+冻结金额",
  payable decimal(32,9) NULL COMMENT "利息",
  receivable decimal(32,9) NULL COMMENT "罚息",
  unclear_cheque decimal(32,9) NULL COMMENT "冻结支票金额 ",
  frozen_fund decimal(32,9) NULL COMMENT "在途冻结金额，除了交易冻结",
  credit_limit decimal(32,9) NULL COMMENT "交易额度、透支额度",
  market_value decimal(32,9) NULL COMMENT "证券市值",
  long_market_value decimal(32,9) NULL COMMENT "多头持仓证券市值",
  short_market_value decimal(32,9) NULL COMMENT "卖空持仓市值",
  fund_market_value decimal(32,9) NULL COMMENT "基金持仓市值",
  bond_market_value decimal(32,9) NULL COMMENT "债券持仓市值",
  net_equity decimal(32,9) NULL COMMENT "净值资产 = 账面余额 + 证券持仓市值（包卖空）",
  margin_value decimal(32,9) NULL COMMENT "股票的证券市值（不包空头）*抵押率。",
  features varchar(65533) NULL COMMENT "辅助信息",
  margin_call decimal(32,9) NULL COMMENT "追保金额",
  margin_call_penalty decimal(32,9) NULL COMMENT "含罚息追保",
  margin_limit decimal(32,9) NULL COMMENT "信用额度，margin额度",
  short_sell_receivable decimal(32,9) NULL COMMENT "卖空罚息",
  net_asset_value_int decimal(32,9) NULL COMMENT "净资产值",
  margin_call_unify decimal(32,9) NULL COMMENT "统一追保金额",
  margin_call_penalty_unify decimal(32,9) NULL COMMENT "统一追保金额含罚息",
  otc_fund_ratio decimal(32,9) NULL COMMENT "风控比率中场外基金计算调节系数",
  created_by varchar(32) NULL COMMENT "创建人",
  updated_by varchar(32) NULL COMMENT "更新人",
  created_time datetime NULL COMMENT "创建时间",
  updated_time datetime NULL COMMENT "更新时间"
) ENGINE=OLAP
DUPLICATE KEY(report_date, agent)
COMMENT "4号报表-现金余额汇总报表"
PARTITION BY RANGE(`report_date`)
(PARTITION p2023 VALUES [('2023-01-01'), ('2024-01-01')))
DISTRIBUTED BY HASH(`report_date`) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p"
);

