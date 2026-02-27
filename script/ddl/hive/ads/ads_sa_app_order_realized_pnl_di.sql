CREATE TABLE IF NOT EXISTS `sahm_ads`.`ads_sa_app_order_realized_pnl_di` (
    init_date STRING COMMENT '交易日期',
    account_owner_id STRING COMMENT 'BSS号',
    client_id STRING COMMENT '恒生号',
    member_id STRING COMMENT '用户ID',
    hs_no STRING COMMENT '华盛号/sahm_id',
    asset_account_id STRING  COMMENT '证券号',
    fund_account STRING COMMENT '资金号',
    exchange_type string COMMENT '市场',
    money_type STRING COMMENT '币种:USD/SAR',
    order_id string COMMENT '订单号',
    order_status STRING COMMENT '订单状态',
    is_wearing int COMMENT '是否穿仓：1-是，0-否',
    entrust_bs string COMMENT '买卖方向:1-买入开仓,2-卖出平仓,3-买入平仓,4-卖出开仓',
    st_trade_date STRING COMMENT '首笔成交日期',
    ed_trade_date STRING COMMENT '最后成交日期',
    stock_code STRING COMMENT '股票',
    stock_name STRING COMMENT '股票名称',
    stock_type STRING COMMENT '股票类型',
    stock_name_sa STRING COMMENT '股票沙文名称',
    stock_name_en STRING COMMENT '股票英文名称',
    quantity DECIMAL(32,9) COMMENT '数量',
    amount DECIMAL(32,9) COMMENT '交易金额(不含费用)',
    order_fee DECIMAL(32,9) COMMENT '交易费用',
    proceeds DECIMAL(32,9) COMMENT '流水金额(交易金额+费用)',
    cost_change DECIMAL(32,9) COMMENT '成本基础变动值',
    realized_pnl DECIMAL(32,9) COMMENT '盈亏金额',
    include_close INT COMMENT '是否有平仓：1-是，0-否',
    created_time string COMMENT '创建时间',
    updated_time string COMMENT '更新时间'
)comment '已结束订单成本收益流水表'
PARTITIONED BY (
 `ds` STRING COMMENT '交易日',`market` STRING COMMENT '市场')
ROW FORMAT SERDE
 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';