--  邀请获客中间表轻度聚合表，根据邀请人聚合
DROP TABLE IF EXISTS sahm_ads.ads_sa_data_user_invite_relation_data_agg_di;
CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_user_invite_relation_data_agg_di
(
    `inviter_be_invited` int COMMENT '邀请人是否被邀请',
    `inviter_id`         string COMMENT '邀请人Id',
    `invited_date`       string COMMENT '受邀人被邀请日期',
    `be_invited_way`     int COMMENT '受邀人被邀请方式, 1: 邀请链接注册, 2: 邀请码注册, 3: 开户填码, 4: 入资填码',
    `reg_cnt`            int COMMENT '当日注册受邀人数',
    `open_cnt`           int COMMENT '当日首开户受邀人数',
    `open_sa_cnt`        int COMMENT '当日开沙户受邀人数',
    `open_us_cnt`        int COMMENT '当日开美户受邀人数',
    `assets_in_cnt`      int COMMENT '当日首转入资产受邀人数',
    `assets_in_standard` int COMMENT '当日首转入资产达标人数',
    `trade_cnt`          int COMMENT '当日首交易受邀人数'
)
    COMMENT '邀请人获客聚合表'
    PARTITIONED by (
        `ds` string COMMENT '分区字段(yyyy-MM-dd)')
    row FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    stored as INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
    LOCATION
        's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_data_user_invite_relation_data_agg_di';