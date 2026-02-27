-- 发票数据
DROP TABLE IF EXISTS sahm_ads.ads_sa_bss_report_margin_load_balance_summary_di;
CREATE EXTERNAL TABLE `sahm_ads.ads_sa_bss_report_margin_load_balance_summary_di`(
  `init_date`                  string            COMMENT '数据日期',
  `client_id`                  string            COMMENT '恒生号',
  `fund_account`               string            COMMENT '资金账号',
  `english_name`               string            COMMENT '客户英文名',
  `money_account_category`     string            COMMENT '账户类别',
  `money_account_status`       string            COMMENT '账户状态',
  `org_flag`                   string            COMMENT '客户类别 1：个人，2：机构，3：自营',
  `owner_status`               string            COMMENT '客户状态 1：正常，2：冻结，3：挂失，4：销户，5：休眠',
  `unadjust_load_balance_sar`  decimal(32,9)     COMMENT '账面结余',
  `unadjust_load_balance_usd`  decimal(32,9)     COMMENT '账面结余',
  `unadjust_load_balance_cny`  decimal(32,9)     COMMENT '账面结余',
  `unadjust_load_balance_hkd`  decimal(32,9)     COMMENT '账面结余',
  `credit_balance_sar`         decimal(32,9)     COMMENT '账面余额',
  `credit_balance_usd`         decimal(32,9)     COMMENT '账面余额',
  `credit_balance_cny`         decimal(32,9)     COMMENT '账面余额',
  `credit_balance_hkd`         decimal(32,9)     COMMENT '账面余额',
  `first_stock_name`           string            COMMENT '持仓第一股票名称',
  `first_stock_code`           string            COMMENT '持仓第一股票代码',
  `first_stock_value`          decimal(32,9)     COMMENT '持仓第一股票市值',
  `fisrt_value_of_total_per`   string            COMMENT '持仓第一股票占比',
  `second_stock_name`          string            COMMENT '持仓第二股票名称',
  `second_stock_code`          string            COMMENT '持仓第二股票代码',
  `second_stock_value`         decimal(32,9)     COMMENT '持仓第二股票市值',
  `second_value_of_total_per`  string            COMMENT '持仓第二股票占比',
  `third_stock_name`           string            COMMENT '持仓第三股票名称',
  `third_stock_code`           string            COMMENT '持仓第三股票代码',
  `third_stock_value`          decimal(32,9)     COMMENT '持仓第三股票市值',
  `third_value_of_total_per`   string            COMMENT '持仓第三股票占比',
  `market_value_sar`           decimal(32,9)     COMMENT '股票市值',
  `market_value_usd`           decimal(32,9)     COMMENT '股票市值',
  `market_value_cny`           decimal(32,9)     COMMENT '股票市值',
  `market_value_hkd`           decimal(32,9)     COMMENT '股票市值',
  `usd_rate`                   decimal(22,8)     COMMENT '账面汇率',
  `hkd_rate`                   decimal(22,8)     COMMENT '账面汇率',
  `chn_rate`                   decimal(22,8)     COMMENT '账面汇率',
  `load_data_time`             string            COMMENT '数据写入hive表时间')
COMMENT 'margin欠款用户数据'
PARTITIONED BY (
  `ds` string COMMENT '营业日分区')
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_margin_load_balance_summary_di'