    CREATE TABLE IF NOT EXISTS `sahm_ads`.`ads_sa_data_appsflyer_summary_di`(
    channel_id BIGINT comment '渠道ID'
    ,init_date DATE comment '数据日期'
    ,install_cnt int comment '激活用户数'
    ,reg_cnt   int   comment '注册用户数'
    ,open_cnt   int   comment '首开户用户数'
    ,first_asset_cnt int comment '首入资用户数'
    ,first_asset_in_balance decimal(32,9) comment '首入资金额'
    ,asset_cnt int comment '入资用户数(不包含首入资)'
    ,asset_in_balance decimal(32,9) comment '入资金额(不包含首入资)'
    ,trade_cnt int comment '交易用户数'
    ,new_reg_cnt int comment '新户注册用户数'
    ,new_open_cnt int comment '新户开户用户数'
    ,new_first_asset_cnt int comment '新户首入资用户数'
    ,new_first_asset_in_balance decimal(32,9)  comment '新户首入资金额'
    ,new_asset_cnt int comment '新户入资用户数'
    ,new_asset_in_balance decimal(32,9)  comment '新户入资金额'
    ,new_trade_cnt int comment '新户交易用户数'
    ,created_time DATETIME comment '生成时间'
    ,updated_time DATETIME COMMENT '更新时间'
)ENGINE=OLAP
DUPLICATE KEY(channel_id,init_date)
COMMENT "DATA-AF广告渠道数据"
PARTITION BY RANGE(init_date)(
    START ("2023-10-01") END ("2025-09-20") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(init_date) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p",
    "enable_persistent_index" = 'true'
);