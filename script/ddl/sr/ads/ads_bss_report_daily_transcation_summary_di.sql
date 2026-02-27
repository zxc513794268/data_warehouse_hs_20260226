CREATE TABLE sahm_ads.ads_bss_report_daily_transcation_summary_di (
  `init_date` date NULL COMMENT "报表日期,格式:20230101",
  `market` varchar(8) NULL COMMENT "市场",
  `stock_type` varchar(8) NULL COMMENT "股票类型",
  `money_type` varchar(8) NULL COMMENT "币种",
  `account_status` varchar(8) NULL COMMENT "账户状态",
  `client_type` varchar(20) NULL COMMENT "客户类型",
  `entrust_bs` varchar(8) NULL COMMENT "买卖方向",
  `broker` varchar(16) NULL COMMENT "交易平台",
  `gross_amount` decimal128(32, 9) NULL COMMENT "成交额",
  `accrued_interest` decimal128(32, 9) NULL COMMENT "买卖债卷利息",
  `fare0` decimal128(32, 9) NULL COMMENT "佣金",
  `fare1` decimal128(32, 9) NULL COMMENT "印花税",
  `fare2` decimal128(32, 9) NULL COMMENT "交易费",
  `fare3` decimal128(32, 9) NULL COMMENT "交易征费",
  `fare4` decimal128(32, 9) NULL COMMENT "待用1",
  `fare5` decimal128(32, 9) NULL COMMENT "待用2",
  `fare6` decimal128(32, 9) NULL COMMENT "待用3",
  `fare7` decimal128(32, 9) NULL COMMENT "待用4",
  `fare8` decimal128(32, 9) NULL COMMENT "待用5",
  `fare9` decimal128(32, 9) NULL COMMENT "",
  `farex` decimal128(32, 9) NULL COMMENT "结算费",
  `farey` decimal128(32, 9) NULL COMMENT "",
  `net_amount` decimal128(32, 9) NULL COMMENT "净成交额",
  `gross_buy` decimal128(32, 9) NULL COMMENT "交易所(HKEX)平台的买入成交额",
  `gross_sell` decimal128(32, 9) NULL COMMENT "交易所(HKEX)平台的卖出成交额",
  `bought` decimal128(32, 9) NULL COMMENT "不收印花税的买入成交额",
  `sold` decimal128(32, 9) NULL COMMENT "不收印花税的卖出成交额",
  `trade_date` int(11) NULL COMMENT "交易日期,格式类似20171019",
  `settlement_date` int(11) NULL COMMENT "清算日期,格式类似20171019",
  `source_table` varchar(32) NULL COMMENT "源表",
  `created_time` datetime NULL COMMENT "创建时间",
  `updated_time` datetime NULL COMMENT "更新时间",
  `is_va_etf` INT  COMMENT  '股票是否虚拟货币',
  `is_index_option`  INT COMMENT  '股票是否指数期权'
) ENGINE=OLAP 
DUPLICATE KEY(`init_date`, `market`, `stock_type`)
COMMENT "沙特报表-10号报表"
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
