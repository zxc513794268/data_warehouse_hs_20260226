CREATE TABLE ads_sa_app_history_stock_trade_order_di
(
    asset_account_id    bigint(20)   NOT NULL COMMENT "资金账号",
    entrust_date        varchar(8)   NOT NULL COMMENT "委托日期",
    trade_status        varchar(8)   NOT NULL COMMENT "订单状态",
    stock_code          varchar(100) NOT NULL COMMENT "股票代码",
    init_date           varchar(20) NULL COMMENT "数据日期",
    account_owner_id    bigint(20) NULL COMMENT "客户账号",
    market              varchar(8) NULL COMMENT "市场类型",
    order_id            bigint(20) NULL COMMENT "订单ID",
    stock_name          varchar(200) NULL COMMENT "股票名称",
    entrust_side        varchar(8) NULL COMMENT "委托买卖方向",
    entrust_time        datetime NULL COMMENT "委托时间",
    entrust_quantity decimal128(32, 9) NULL COMMENT "委托数量",
    entrust_price decimal128(32, 9) NULL COMMENT "委托价格",
    trade_quantity decimal128(32, 9) NULL COMMENT "成交数量",
    trade_price decimal128(32, 9) NULL COMMENT "成交价格",
    success_amount decimal128(32, 9) NULL COMMENT "成交金额",
    transact_time       datetime NULL COMMENT "成交时间",
    trade_date          varchar(8) NULL COMMENT "交易日期",
    stock_type          varchar(20) NULL COMMENT "证券类别",
    price_entrust_limit varchar(20) NULL COMMENT "委托属性",
    time_in_force       varchar(20) NULL COMMENT "订单时效性(有效期类型)",
    expire_day          varchar(20) NULL COMMENT "订单过期天数(有效期)",
    arabic_name         varchar(200) NULL COMMENT "阿语股票名称简称",
    arabic_abbr_name    varchar(200) NULL COMMENT "阿语股票名称全称",
    display_size        varchar(20) NULL COMMENT "冰山订单标识",
    contract_size       int(11) NULL COMMENT "合约张数-期权",
    expire_date           varchar(20) NULL COMMENT "沙股GTD订单过期日期，美股为空",
    created_time        datetime NULL COMMENT "创建时间",
    updated_time        datetime NULL COMMENT "更新时间"
) ENGINE=OLAP
    DUPLICATE KEY(asset_account_id, entrust_date, trade_status, stock_code)
COMMENT "账户分析-交易日历月盈亏数据"
DISTRIBUTED BY HASH(entrust_date) BUCKETS 12
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);