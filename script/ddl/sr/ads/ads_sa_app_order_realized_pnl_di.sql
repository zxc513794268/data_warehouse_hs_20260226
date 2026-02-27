CREATE TABLE IF NOT EXISTS `sahm_ads`.`ads_sa_app_order_realized_pnl_di`(
    order_id BIGINT COMMENT  '订单号',
    exchange_type VARCHAR(10) COMMENT '市场',
    init_date DATE COMMENT '数据日期',
    asset_account_id BIGINT  COMMENT '证券号',
    account_owner_id BIGINT COMMENT 'BSS号',
    client_id BIGINT COMMENT '恒生号',
    member_id BIGINT COMMENT '用户ID',
    hs_no BIGINT COMMENT '华盛号/sahm_id',
    fund_account BIGINT COMMENT '资金号',
    money_type VARCHAR(10) COMMENT '币种:USD/SAR',
    is_wearing TINYINT COMMENT '是否穿仓:1-是,0-否',
    order_status TINYINT COMMENT '订单状态',
    entrust_bs TINYINT COMMENT '买卖方向:1-买入开仓,2-卖出平仓,3-买入平仓,4-卖出开仓',
    st_trade_date DATE COMMENT '首笔成交日期',
    ed_trade_date DATE COMMENT '最后成交日期',
    stock_code VARCHAR(300) COMMENT '股票',
    stock_name VARCHAR(300) COMMENT '股票名称',
    stock_type VARCHAR(100) COMMENT '股票类型',
    stock_name_sa VARCHAR(300) COMMENT '股票沙文名称',
    stock_name_en VARCHAR(300) COMMENT '股票英文名称',
    quantity DECIMAL(32,9) COMMENT '数量',
    amount DECIMAL(32,9) COMMENT '交易金额(不含费用)',
    order_fee DECIMAL(32,9) COMMENT '交易费用',
    proceeds DECIMAL(32,9) COMMENT '流水金额(交易金额+费用)',
    cost_change DECIMAL(32,9) COMMENT '成本基础变动值',
    realized_pnl DECIMAL(32,9) COMMENT '盈亏金额',
    include_close TINYINT COMMENT '是否有平仓：1-是，0-否',
    created_time DATETIME COMMENT '创建时间',
    updated_time DATETIME COMMENT '更新时间'
)ENGINE=OLAP
DUPLICATE KEY(`order_id`,`exchange_type`)
COMMENT "订单已实现盈亏流水表"
DISTRIBUTED BY HASH(`order_id`) BUCKETS 3
PROPERTIES(
"replication_num" = "3"
, "in_memory" = "false"
, "storage_format" = "DEFAULT"
, "enable_persistent_index" = "true"
, "compression" = "LZ4"
);