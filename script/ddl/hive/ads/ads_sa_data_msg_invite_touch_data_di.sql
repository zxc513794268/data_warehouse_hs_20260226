-- 消息触达表
DROP TABLE IF EXISTS sahm_ads.ads_sa_data_msg_invite_touch_data_di;
CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_msg_invite_touch_data_di
(
    `msg_type`               int COMMENT '触达渠道，1：短信， 2：Push，3：站内信，4：邮箱',
    `reach_total_cnt`        int COMMENT '触达人数',
    `reach_app_open_cnt`     int COMMENT '触达之后App打开人数',
    `reach_open_account_cnt` int COMMENT '触达之后开户人数',
    `reach_charge_cnt`       int COMMENT '触达之后入金人数',
    `reach_trade_cnt`        int COMMENT '触达之后交易人数',
    `report_date`    string COMMENT '业务日期'
)
    COMMENT '消息触达报表'
    PARTITIONED by (
        `ds` string COMMENT '分区字段(yyyy-MM-dd), 业务意义（推送日期）')
    row FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    stored as INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
    LOCATION
        's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_data_msg_invite_touch_data_di';