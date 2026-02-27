CREATE EXTERNAL TABLE sahm_ads.ads_sa_app_history_stock_trade_order_di
(
    init_date           string COMMENT '数据日期',
    account_owner_id    string COMMENT '客户账号',
    asset_account_id    string COMMENT '资金账号',
    market              string COMMENT '市场类型',
    stock_code          string COMMENT '股票代码',
    stock_name          string COMMENT '股票名称',
    entrust_side        string COMMENT '买卖方向',
    trade_status        string COMMENT '订单状态',
    entrust_date        string COMMENT '委托日期（各市场对应时区）',
    entrust_time        string COMMENT '委托时间（各市场对应时区）',
    entrust_quantity    decimal(32, 9) COMMENT '委托数量',
    entrust_price       decimal(32, 9) COMMENT '委托价格',
    trade_quantity      decimal(32, 9) COMMENT '成交数量',
    trade_price         decimal(32, 9) COMMENT '成交价格',
    success_amount      decimal(32, 9) COMMENT '成交金额',
    trade_date          string COMMENT '交易日期',
    stock_type          string COMMENT '证券类别',
    price_entrust_limit string COMMENT '委托属性',
    time_in_force       string COMMENT '订单时效性(有效期类型)',
    expire_day          string COMMENT '订单过期天数(有效期)',
    arabic_name         string COMMENT '阿语股票名称简称',
    arabic_abbr_name    string COMMENT '阿语股票名称全称',
    created_time        string COMMENT '创建时间',
    updated_time        string COMMENT '更新时间',
    transact_time       string COMMENT '成交时间',
    order_id            string COMMENT '订单ID',
    display_size        string COMMENT '冰山单标识',
    contract_size       string COMMENT '合约张数-期权，默认为1',
    expire_date         string COMMENT '沙股GTD订单过期日期，美股为空',
    data_load_time      string COMMENT 'hive数据加载时间'
)
    COMMENT 'SA历史订单数据表'
    PARTITIONED BY ( ds string)
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
    LOCATION
        's3://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_app_history_stock_trade_order_di';

alter table sahm_ads.ads_sa_app_history_stock_trade_order_di add columns (
    trade_platform int comment '交易平台',
    reject_code string comment '拒绝代码',
    reject_param string comment '拒绝参数'
) cascade;