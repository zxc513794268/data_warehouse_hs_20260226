drop table if exists sahm_dws.dws_sas_ast_client_asset_inf_di;
CREATE TABLE sahm_dws.dws_sas_ast_client_asset_inf_di
(
    init_date            DATE COMMENT '数据日期',
    member_id            VARCHAR(256) COMMENT '用户ID',
    client_id            VARCHAR(256) COMMENT '客户号',
    fund_account         VARCHAR(256) COMMENT '资金账号',
    money_type           VARCHAR(256) COMMENT '币种',
    stock_balance        DECIMAL(32, 9) COMMENT '股票市值',
    fund_balance         DECIMAL(32, 9) COMMENT '现金可用',
    onload_balance       DECIMAL(32, 9) COMMENT '在途资金',
    inflated_balance     DECIMAL(32, 9) COMMENT '虚增金额',
    freeze_balance       DECIMAL(32, 9) COMMENT '冻结资金',
    current_net_balance  DECIMAL(32, 9) COMMENT '资产净值',
    bfo_net_balance      DECIMAL(32, 9) COMMENT '期初资产净值',
    bfo_stock_balance    DECIMAL(32, 9) COMMENT '期初股票市值',
    bfo_fund_balance     DECIMAL(32, 9) COMMENT '起初现金可用',
    net_deposit_balance  DECIMAL(32, 9) COMMENT '净入金',
    net_transfer_balance DECIMAL(32, 9) COMMENT '净转入',
    adjust_balance       DECIMAL(32, 9) COMMENT '调整金额',
    day_profit           DECIMAL(32, 9) COMMENT '日盈亏金额',
    day_profit_ratio     DECIMAL(32, 9) COMMENT '日盈亏率',
    field_1              VARCHAR(1024) COMMENT '备用字段',
    created_by           VARCHAR(256) COMMENT '创建人',
    updated_by           VARCHAR(256) COMMENT '更新人',
    created_time         VARCHAR(256) COMMENT '创建时间',
    updated_time         VARCHAR(256) COMMENT '更新时间'
)
    ENGINE = OLAP
    DUPLICATE  KEY(init_date, member_id, client_id, fund_account)
COMMENT "账户日资产及盈亏表"
 PARTITION BY RANGE(init_date)
(
    START ("2023-01-01") END ("2024-02-21") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(money_type) BUCKETS 3
PROPERTIES (
"replication_num" = "2",
"dynamic_partition.enable" = "true",
"dynamic_partition.time_unit" = "DAY",
"dynamic_partition.time_zone" = "Asia/Shanghai",
"dynamic_partition.start" = "-2147483648",
"dynamic_partition.end" = "5",
"dynamic_partition.prefix" = "p",
"dynamic_partition.buckets" = "2",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);

