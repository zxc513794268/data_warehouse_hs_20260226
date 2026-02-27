CREATE EXTERNAL TABLE sahm_dim.dim_sa_trade_date_df
(
    trade_date           STRING COMMENT '日期',
    hk_trd_status        STRING COMMENT '日期状态-HK',
    us_trd_status        STRING COMMENT '日期状态-US',
    tv_trd_status        STRING COMMENT '日期状态-TV',
    a_trd_status         STRING COMMENT '日期状态-SZ',
    fund_trd_status      STRING COMMENT '日期状态-基金',
    bond_trd_status      STRING COMMENT '日期状态-债券',
    is_trd_status        STRING COMMENT '否交易日',
    weeknum              STRING COMMENT '日期对应的星期',
    week_st_date         STRING COMMENT '周开始日期',
    week_ed_date         STRING COMMENT '周结束日期',
    month_st_date        STRING COMMENT '月开始日期',
    month_ed_date        STRING COMMENT '月结束日期',
    month_st_status_hk   STRING COMMENT '是否为月初交易日-HK',
    month_st_status_us   STRING COMMENT '是否为月初交易日-US',
    month_ed_status_hk   STRING COMMENT '是否为月末交易日-HK',
    month_ed_status_us   STRING COMMENT '是否为月末交易日—US',
    month_ed_status_fund STRING COMMENT '是否为月末交易日-fund',
    month_ed_status_bond STRING COMMENT '是否为月末交易日—bond',
    month_ed_status      STRING COMMENT '是否为月末交易日',
    created_time         TIMESTAMP COMMENT '创建时间',
    updated_time         TIMESTAMP COMMENT '创建时间'
)
    COMMENT '日期维度表'
    STORED AS PARQUET;
