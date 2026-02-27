CREATE TABLE sahm_ads.ads_bss_report_daily_transcation_summary_v2_di (
  `init_date` date NULL COMMENT "报表日期,格式:yyyy-MM-dd",
  `init_month` int(11) NULL COMMENT "营业日月份,格式:yyyyMM",
  `market` varchar(20) NULL COMMENT "市场",
  `stock_type` varchar(20) NULL COMMENT "股票类型",
  `balance_log_date` int(11) NULL COMMENT "营业日期,yyyyMMdd",
  `trade_date` int(11) NULL COMMENT "交易日期,格式:yyyyMMdd",
  `clear_date` int(11) NULL COMMENT "清算日期,格式:yyyyMMdd",
  `money_type` varchar(10) NULL COMMENT "币种",
  `account_status` tinyint(4) NULL COMMENT "账户状态",
  `client_type` varchar(10) NULL COMMENT "客户类型",
  `entrust_bs` varchar(10) NULL COMMENT "买卖方向",
  `broker` varchar(50) NULL COMMENT "交易平台",
  `gross_amount` decimal128(32, 9) NULL COMMENT "成交额",
  `notional_amount` decimal128(32, 9) NULL COMMENT "期权名义成交额",
  `net_interest_accrued` decimal128(32, 9) NULL COMMENT "买卖债卷利息",
  `broker_commission` decimal128(32, 9) NULL COMMENT "券商方佣金(预留字段，当前人工维护默认0)",
  `fare0` decimal128(32, 9) NULL COMMENT "佣金（沙特:Commission）",
  `fare1` decimal128(32, 9) NULL COMMENT "印花税(沙特:CMA Fee)",
  `fare2` decimal128(32, 9) NULL COMMENT "交易费(沙特:Exchange Fee)",
  `fare3` decimal128(32, 9) NULL COMMENT "交易征费(沙特:Settlement Fee)",
  `fare4` decimal128(32, 9) NULL COMMENT "待用1(沙特:SafeKeeping Fee)",
  `fare5` decimal128(32, 9) NULL COMMENT "待用2(沙特:Clearing Fee)",
  `fare6` decimal128(32, 9) NULL COMMENT "待用3",
  `fare7` decimal128(32, 9) NULL COMMENT "待用4",
  `fare8` decimal128(32, 9) NULL COMMENT "待用5",
  `fare9` decimal128(32, 9) NULL COMMENT "",
  `farex` decimal128(32, 9) NULL COMMENT "结算费(沙特:VAT)",
  `farey` decimal128(32, 9) NULL COMMENT "",
  `net_amount` decimal128(32, 9) NULL COMMENT "交收金额",
  `ae_rebate` decimal128(32, 9) NULL COMMENT "经纪人返佣",
  `waved_charge` decimal128(32, 9) NULL COMMENT "因某种原因免除客户的费用",
  `net_income` decimal128(32, 9) NULL COMMENT "总收入{(佣金+平台费）-(经纪人返佣+券商方佣金)}",
  `trade_num` int(11) NULL COMMENT "交易笔数(订单数)",
  `created_time` datetime NULL COMMENT "创建时间",
  `updated_time` datetime NULL COMMENT "更新时间"
) ENGINE=OLAP 
DUPLICATE KEY(`init_date`, `init_month`, `market`, `stock_type`)
COMMENT "22号报表"
PARTITION BY RANGE(init_date)(
    START ("2023-01-01") END ("2023-08-24") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(`init_date`) BUCKETS 3 
PROPERTIES (
"replication_num" = "3",
"dynamic_partition.enable" = "true",
"dynamic_partition.time_unit" = "DAY",
"dynamic_partition.end" = "5",
"dynamic_partition.prefix" = "p"
);
