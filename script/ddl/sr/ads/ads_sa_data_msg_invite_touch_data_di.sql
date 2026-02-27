CREATE TABLE IF NOT EXISTS sahm_ads.ads_sa_data_msg_invite_touch_data_di
(
    `msg_type`               int(2) COMMENT '触达渠道，1：短信， 2：Push，3：站内信，4：邮箱',
    `report_date`            date COMMENT '报表日期',
    `reach_total_cnt`        int(11) COMMENT '触达人数',
    `reach_app_open_cnt`     int(8) COMMENT '触达之后App打开人数',
    `reach_open_account_cnt` int(8) COMMENT '触达之后开户人数',
    `reach_charge_cnt`       int(8) COMMENT '触达之后入金人数',
    `reach_trade_cnt`        int(8) COMMENT '触达之后交易人数'
) ENGINE=OLAP
PRIMARY KEY(`msg_type`, `report_date`)
COMMENT "消息触达表"
(PARTITION p2023 VALUES [('2023-01-01'), ('2024-01-01')))
DISTRIBUTED BY HASH(`report_date`) BUCKETS 3
PROPERTIES(
              "dynamic_partition.enable" = "true",
              "dynamic_partition.time_unit" = "DAY",
              "dynamic_partition.end" = "5",
              "dynamic_partition.prefix" = "p"
          );

