--@author:   junpeng.quan
--@time:     2024/6/14 16:23
--@version:  1.0.0
--@desc:     
--@modify:   


CREATE TABLE `sahm_ads`.`ads_sa_ast_client_asset_inf_di` (
  `init_date`            date             COMMENT "数据日期",
  `member_id`            varchar(20)      COMMENT "用户ID",
  `client_id`            varchar(20)      COMMENT "客户号",
  `fund_account`         varchar(20)      COMMENT "资金账号",
  `money_type`           varchar(10)      COMMENT "币种",
  `stock_balance`        decimal(32,9)    COMMENT "股票市值",
  `fund_balance`         decimal(32,9)    COMMENT "现金可用",
  `onload_balance`       decimal(32,9)    COMMENT "在途资金",
  `inflated_balance`     decimal(32,9)    COMMENT "虚增金额",
  `freeze_balance`       decimal(32,9)    COMMENT "冻结资金",
  `current_net_balance`  decimal(32,9)    COMMENT "资产净值",
  `bfo_net_balance`      decimal(32,9)    COMMENT "期初资产净值",
  `bfo_stock_balance`    decimal(32,9)    COMMENT "期初股票市值",
  `bfo_fund_balance`     decimal(32,9)    COMMENT "起初现金可用",
  `net_deposit_balance`  decimal(32,9)    COMMENT "净入金",
  `net_transfer_balance` decimal(32,9)    COMMENT "净转入",
  `adjust_balance`       decimal(32,9)    COMMENT "调整金额",
  `day_profit`           decimal(32,9)    COMMENT "日盈亏金额",
  `day_profit_ratio`     decimal(32,9)    COMMENT "日盈亏率",
  `field_1`              varchar(1024)    COMMENT "备用字段",
  `created_by`           varchar(256)     COMMENT "创建人",
  `updated_by`           varchar(256)     COMMENT "更新人",
  `created_time`         varchar(256)     COMMENT "创建时间",
  `updated_time`         varchar(256)     COMMENT "更新时间",
  `sar_rate`             decimal(32, 9)   COMMENT "转sar汇率",
  `usd_rate`             decimal(32, 9)   COMMENT "转sar汇率"
) ENGINE=OLAP
PRIMARY KEY(`init_date`, `member_id`, `client_id`, `fund_account`, `money_type`)
COMMENT "用户每日资产"
PARTITION BY RANGE(init_date)(
    START ("2023-05-01") END ("2024-08-01") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(`member_id`) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p",
    "enable_persistent_index" = "false"
);