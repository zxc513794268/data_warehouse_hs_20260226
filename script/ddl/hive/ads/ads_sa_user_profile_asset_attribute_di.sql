--@author:   junpeng.quan
--@time:     2024/5/26 14:54
--@version:  1.0.0
--@desc:     
--@modify:

USE sahm_ads;

DROP TABLE IF EXISTS ads_sa_user_profile_asset_attribute_di;

CREATE EXTERNAL TABLE IF NOT EXISTS ads_sa_user_profile_asset_attribute_di
(
    init_date                           STRING COMMENT '数据日期',
    member_id                           STRING COMMENT '用户ID',
    hs_no                               STRING COMMENT '华盛号',
    client_id                           STRING COMMENT '恒生客户号',
    bss_id                              STRING COMMENT 'BSS客户号',
    first_asset_time                    STRING COMMENT '首入资产时间',
    first_asset_balance                 DECIMAL(32, 9) COMMENT '首入资产金额',
    first_deposit_time                  STRING COMMENT '首入金时间',
    first_deposit_balance               DECIMAL(32, 9) COMMENT '首入金金额',
    stock_balance                       DECIMAL(32, 9) COMMENT '股票市值',
    fund_balance                        DECIMAL(32, 9) COMMENT '现金可用',
    onload_balance                      DECIMAL(32, 9) COMMENT '在途资金',
    inflated_balance                    DECIMAL(32, 9) COMMENT '虚增金额',
    freeze_balance                      DECIMAL(32, 9) COMMENT '冻结资金',
    current_net_balance                 DECIMAL(32, 9) COMMENT '资产净值',
    initial_net_balance                 DECIMAL(32, 9) COMMENT '期初资产净值',
    initial_stock_balance               DECIMAL(32, 9) COMMENT '期初股票市值',
    initial_fund_balance                DECIMAL(32, 9) COMMENT '期初现金可用',
    net_deposit_balance                 DECIMAL(32, 9) COMMENT '净入金',
    net_transfer_balance                DECIMAL(32, 9) COMMENT '净转入',
    total_deposit_assets_amount         DECIMAL(32, 9) COMMENT '累计入资金额',
    total_deposit_assets_count          BIGINT COMMENT '累计入资次数',
    total_deposit_fund_amount           DECIMAL(32, 9) COMMENT '累计入金金额',
    total_deposit_fund_count            BIGINT COMMENT '累计入金次数',
    total_stock_transfer_amount         DECIMAL(32, 9) COMMENT '累计转入股票金额',
    total_stock_transfer_count          BIGINT COMMENT '累计转入股票次数',
    total_withdrawal_assets_amount      DECIMAL(32, 9) COMMENT '累计出资金额',
    total_withdrawal_assets_count       BIGINT COMMENT '累计出资次数',
    total_withdrawal_fund_amount        DECIMAL(32, 9) COMMENT '累计出金金额',
    total_withdrawal_fund_count         BIGINT COMMENT '累计出金次数',
    total_withdrawal_stock_amount       DECIMAL(32, 9) COMMENT '累计转出股票金额',
    total_withdrawal_stock_count        BIGINT COMMENT '累计转出股票次数',
    created_by                          STRING COMMENT '创建人',
    created_time                        TIMESTAMP COMMENT '创建时间',
    updated_by                          STRING COMMENT '更新人',
    updated_time                        TIMESTAMP COMMENT '更新时间',
    first_withdrawal_amount             DECIMAL(32, 9) COMMENT '首次出资金额',
    first_stock_transfer_in_amount      DECIMAL(32, 9) COMMENT '首次转入股票金额',
    withdrawal_assets_ratio             DECIMAL(32, 9) COMMENT '出资比例',
    first_withdrawal_time               STRING COMMENT '首次出资时间',
    us_stock_balance                    DECIMAL(32, 9) COMMENT '持仓市值（USD）',
    sa_stock_balance                    DECIMAL(32, 9) COMMENT '持仓市值（SAR）',
    us_fund_balance                     DECIMAL(32, 9) COMMENT '账面余额（USD）',
    sa_fund_balance                     DECIMAL(32, 9) COMMENT '账面余额（SAR）',
    us_net_balance                      DECIMAL(32, 9) COMMENT '资产净值（USD）',
    sa_net_balance                      DECIMAL(32, 9) COMMENT '资产净值（SAR）',
    last_7_days_average_net_balance     DECIMAL(32, 9) COMMENT '近7天日均资产净值',
    last_7_days_average_net_balance_sar DECIMAL(32, 9) COMMENT '近7天日均资产净值(沙股)',
    last_7_days_average_net_balance_usd DECIMAL(32, 9) COMMENT '近7天日均资产净值(美股)'
) COMMENT '用户标签-资产属性'
    PARTITIONED BY (
        `ds` STRING)
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';