CREATE TABLE IF NOT EXISTS sahm_feature_ads.ads_sa_data_first_open_account_deposit_success_data_df
(
    member_id                             VARCHAR(200)  NULL    COMMENT '用户ID'
    ,reg_date                             DATE          NULL    COMMENT '注册日期'
    ,init_date                            DATE          NULL    COMMENT '报表日期'
    ,reg_time                             VARCHAR(200)  NULL    COMMENT '注册时间'
    ,login_date                           DATE          NULL    COMMENT '登录日期'
    ,login_time                           VARCHAR(200)  NULL    COMMENT '登录时间'
    ,open_date                            DATE          NULL    COMMENT '开户日期'
    ,open_time                            VARCHAR(200)  NULL    COMMENT '开户时间'
    ,deposit_date                         DATE          NULL    COMMENT '入金时间'
    ,deposit_balance                      decimal(32,9) NULL    COMMENT '入金金额'
    ,status                               int           NULL    COMMENT '状态'
) ENGINE=OLAP
DUPLICATE KEY(`member_id`,`reg_date`)
COMMENT "客户首次开户入金信息表"
DISTRIBUTED BY HASH(`member_id`) BUCKETS 3
;