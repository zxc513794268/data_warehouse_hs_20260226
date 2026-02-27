CREATE EXTERNAL TABLE IF NOT EXISTS `sahm_ads.ads_sa_ad_report_daily_facebook_df`(
    `unique_id` STRING COMMENT  '广告的唯一标识',
    `init_date` string COMMENT '数据拉取日期(yyyy-MM-dd)',
    `channel_id` BIGINT COMMENT  '渠道id',
    `media_platform` string COMMENT '媒体平台',
    `account_id` string COMMENT '账号ID',
    `account_name` string COMMENT '账号名称',
    `ad_group_id` string COMMENT '广告组ID',
    `ad_group_name` string COMMENT '广告组名称',
    `ad_id` string COMMENT '广告ID',
    `ad_name` string COMMENT '广告名称',
    `ad_status` string COMMENT '投放状态',
    `landing_page_urls` string COMMENT '落地页链接集合,英文逗号拼接',
    `agent_name` string COMMENT '代理商名称',
    `campaign_id` string COMMENT '广告系列ID',
    `campaign_name` string COMMENT '广告系列名称',
    `book_cost` decimal(32,9) COMMENT '账面消耗',
    `impression_cnt` bigint COMMENT '展示数',
    `click_cnt` bigint COMMENT '点击数',
    `ad_conversions_cnt` DOUBLE COMMENT '转化数-当日',
    `ad_conversions_cnt_weekend` DOUBLE COMMENT '转化数-截止当周',
    `ad_conversions_cnt_monthend` DOUBLE COMMENT '转化数-截止月底',
    `ad_conversions_cnt_current` DOUBLE COMMENT '转化数-截止至今',
    `report_date` string COMMENT '投放明细数据原始日期(yyyy-MM-dd)',
    `ad_type` string COMMENT '广告类型,例如google sem',
    `created_time`      TIMESTAMP      COMMENT  '创建时间',
    `updated_time`      TIMESTAMP      COMMENT  '更新时间',
    `country_code` STRING COMMENT '国家代码'
)
COMMENT 'ad广告投放统计明细表_facebook'
ROW FORMAT SERDE
    'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
    'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
    'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'