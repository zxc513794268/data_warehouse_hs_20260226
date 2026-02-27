CREATE TABLE IF NOT EXISTS `sahm_ads`.`ads_sa_data_appsflyer_summary_di` (
    init_date string comment '数据日期'
    ,channel_id string  comment '渠道ID'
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
    ,created_time string comment '聚合数据生成时间'
    ,updated_time string COMMENT '更新时间'
)comment 'DATA-AF广告渠道数据'
PARTITIONED BY (
 `ds` STRING COMMENT '数据日期分区：yyyy-MM-dd')
ROW FORMAT SERDE
 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';