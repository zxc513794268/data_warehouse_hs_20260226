CREATE TABLE IF NOT EXISTS sahm_ads.ads_sa_data_user_invite_data_his_di
(
    `data_type`              int(2) COMMENT '数据类型，1：历史表， 2:90日内历史获客表',
    `be_invited_way`         int(2) COMMENT '受邀人被邀请方式, 1: 邀请链接注册, 2: 邀请码注册, 3: 开户填码, 4: 入资填码',
    `report_date`            date COMMENT '报表日期',
    `reg_cnt`                int(11) COMMENT '当日注册受邀人数',
    `open_cnt`               int(8) COMMENT '当日开户受邀人数',
    `open_sa_cnt`            int(8) COMMENT '当日开沙户受邀人数',
    `open_us_cnt`            int(8) COMMENT '当日开美户受邀人数',
    `assets_in_cnt`          int(8) COMMENT '当日首转入资产受邀人数',
    `trade_cnt`              int(8) COMMENT '当日首交易受邀人数',
    `reg_turn_sa_ratio`      decimal(5, 4) COMMENT '沙股开户/注册转化率',
    `reg_turn_us_ratio`      decimal(5, 4) COMMENT '美股开户/注册转化率',
    `reg_turn_open_ratio`    decimal(5, 4) COMMENT '开户/注册转化率',
    `reg_turn_deposit_ratio` decimal(5, 4) COMMENT '入资/注册转化率',
    `reg_turn_trade_ratio`   decimal(5, 4) COMMENT '交易/注册转化率'
) ENGINE=OLAP
PRIMARY KEY(`data_type`, `be_invited_way`, `report_date`)
COMMENT "获客历史情况表"
(PARTITION p2023 VALUES [('2023-01-01'), ('2024-01-01')))
DISTRIBUTED BY HASH(`data_type`,`report_date`) BUCKETS 3
PROPERTIES(
              "dynamic_partition.enable" = "true",
              "dynamic_partition.time_unit" = "DAY",
              "dynamic_partition.end" = "5",
              "dynamic_partition.prefix" = "p"
          );