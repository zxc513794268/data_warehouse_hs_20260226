CREATE EXTERNAL TABLE IF NOT EXISTS `sahm_ads.ads_sa_bss_report_daily_transcation_summary_v2_di`(
  `init_date`         string        COMMENT '数据日期',
  `init_month`        int           COMMENT '营业日期月份:yyyyMM',
  `balance_log_date`  string        COMMENT '营业日期,yyyyMMdd',
  `trade_date`        string        COMMENT '交易日期,yyyyMMdd',
  `clear_date`        string        COMMENT '清算日期,yyyyMMdd',
  `market`            string        COMMENT '市场',
  `stock_type`        string        COMMENT '股票类型',
  `money_type`        string        COMMENT '币种',
  `account_status`    string        COMMENT '账户状态',
  `client_type`       string        COMMENT '客户类型',
  `entrust_bs`        string        COMMENT '买卖方向',
  `broker`            string        COMMENT '交易平台',
  `gross_amount`      decimal(32,9) COMMENT '成交额',
  `notional_amount`   decimal(32,9) COMMENT '期权名义成交额(买入张数*multiplier*底层正股的收市价)',
  `net_interest_accrued`  decimal(32,9) COMMENT '买卖债卷利息',
  `broker_commission` decimal(32,9) COMMENT '券商方佣金(预留字段，当前人工维护默认0)',
  `fare0`             decimal(32,9) COMMENT '佣金（沙特:Commission）',
  `fare1`             decimal(32,9) COMMENT '印花税(沙特:CMA Fee)',
  `fare2`             decimal(32,9) COMMENT '交易费(沙特:Exchange Fee)',
  `fare3`             decimal(32,9) COMMENT '交易征费(沙特:Settlement Fee)',
  `fare4`             decimal(32,9) COMMENT '待用1(沙特:SafeKeeping Fee)',
  `fare5`             decimal(32,9) COMMENT '待用2(沙特:Clearing Fee)',
  `fare6`             decimal(32,9) COMMENT '待用3',
  `fare7`             decimal(32,9) COMMENT '待用4',
  `fare8`             decimal(32,9) COMMENT '待用5',
  `fare9`             decimal(32,9) COMMENT '',
  `farex`             decimal(32,9) COMMENT '结算费(沙特:VAT)',
  `farey`             DECIMAL(32,9) COMMENT  '',
  `net_amount`        decimal(32,9) COMMENT '交收金额',
  `ae_rebate`         decimal(32,9) COMMENT '经纪人返佣',
  `waved_charge`      decimal(32,9) COMMENT '预留字段:因某种原因免除客户的费用',
  `net_income`        decimal(32,9) COMMENT '总收入{(佣金+平台费）-(经纪人返佣+券商方佣金)}',
  `trade_num`         INT           COMMENT '交易笔数(订单数)',
  `created_by`        STRING        COMMENT  '创建人',
  `updated_by`        STRING        COMMENT  '更新人',
  `created_time`      timestamp     COMMENT '创建时间',
  `updated_time`      timestamp     COMMENT '更新时间')
COMMENT '22号报表'
PARTITIONED BY (
  `ds` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_daily_transcation_summary_v2_di'