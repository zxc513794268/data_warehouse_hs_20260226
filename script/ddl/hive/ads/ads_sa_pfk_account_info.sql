CREATE EXTERNAL TABLE sahm_ads.ads_sa_pfk_account_info
(
    member_id                 STRING COMMENT '用户ID',
    hs_no                     STRING COMMENT '华盛号',
    client_id                 STRING COMMENT '客户号',
    account_owner_id          STRING COMMENT 'bss id',
    approximate_annual_income INT COMMENT '年收入',
    approximate_net_worth     INT COMMENT '净值资产',
    source_of_income          STRING COMMENT '收入来源(可能有多个,逗号拼接)',
    investment_objective      INT COMMENT '投资目标',
    employment_status         INT COMMENT '就业状态',
    position_title            INT COMMENT '职位',
    id_no_end_date            STRING COMMENT '证件有效期结束',
    opened_date               STRING COMMENT '开户日期',
    birth_date                STRING COMMENT '出生日期',
    created_time              STRING COMMENT '数据写入hive时间',
    updated_time              STRING COMMENT '数据写入hive时间'
)
    COMMENT '评分卡客户开户申请信息表'
    STORED AS PARQUET;
