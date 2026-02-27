-- 获客每日表
DROP TABLE IF EXISTS sahm_ads.ads_sa_data_user_invite_data_res_di;
CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_user_invite_data_res_di
(
    `data_type`      int COMMENT '数据类型，1：每日表， 2:90日内每日获客表',
    `be_invited_way` int COMMENT '受邀人被邀请方式, 1: 邀请链接注册, 2: 邀请码注册, 3: 开户填码, 4: 入资填码',
    `reg_cnt`        int COMMENT '当日注册受邀人数',
    `open_sa_cnt`    int COMMENT '当日开沙户受邀人数',
    `open_us_cnt`    int COMMENT '当日开美户受邀人数',
    `open_cnt`       int COMMENT '当日开户受邀人数',
    `assets_in_cnt`  int COMMENT '当日首转入资产受邀人数',
    `trade_cnt`      int COMMENT '当日首交易受邀人数',
    `report_date`    string COMMENT '业务日期'
)
    COMMENT '获客每日情况表'
    PARTITIONED by (
        `ds` string COMMENT '分区字段(yyyy-MM-dd)')
    row FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    stored as INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
    LOCATION
        's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_data_user_invite_data_res_di';