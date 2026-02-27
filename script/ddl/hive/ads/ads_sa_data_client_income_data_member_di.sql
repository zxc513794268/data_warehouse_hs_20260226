CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_client_income_data_member_di
(
    init_date                STRING COMMENT '数据日期',
    trade_date               STRING COMMENT '交易日期',
    member_id                STRING COMMENT '客户id',
    exchange_type            STRING COMMENT '市场',
    money_type               STRING COMMENT '币种',
    trade_fare0_stock        DECIMAL(32, 9) COMMENT '交易佣金-正股',
    trade_farex_stock        DECIMAL(32, 9) COMMENT '交易其他代收费用-正股',
    trade_fare0_der          DECIMAL(32, 9) COMMENT '交易佣金-非正股',
    trade_farex_der          DECIMAL(32, 9) COMMENT '交易其他代收费用-非正股',
    trade_fare0_other        DECIMAL(32, 9) COMMENT '交易佣金-其他',
    trade_farex_other        DECIMAL(32, 9) COMMENT '交易其他代收费用-其他',
    stock_transfer_net_fee   DECIMAL(32, 9) COMMENT '转股净收入',
    stock_transfer_other_fee DECIMAL(32, 9) COMMENT '转股代收费用',
    penalty                  DECIMAL(32, 9) COMMENT '美股融资收入:沙股融资Free Margin收入',
    short_penalty            DECIMAL(32, 9) COMMENT '美股融券收入:沙股融资Murabaha收入',
    total_income             DECIMAL(32, 9) COMMENT '总收入',
    total_income_act_sa        DECIMAL(32, 9) COMMENT '沙股实际总收入',
    total_income_act_us_stock  DECIMAL(32, 9) COMMENT '美股正股股实际总收入',
    total_income_act_us_option DECIMAL(32, 9) COMMENT '美股期权股实际总收入',
    created_by               STRING COMMENT '创建人',
    updated_by               STRING COMMENT '更新人',
    created_time             TIMESTAMP COMMENT '创建时间',
    updated_time             TIMESTAMP COMMENT '更新时间'
)
    COMMENT '用户资产表,业务主键(ds+member_id+exchange_type+money_type)'
    PARTITIONED BY (
        ds STRING)
    STORED AS PARQUET;