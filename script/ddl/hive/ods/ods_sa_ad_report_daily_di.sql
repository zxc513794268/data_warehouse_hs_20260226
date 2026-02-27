CREATE EXTERNAL TABLE sahm_ods.ods_sa_ad_report_daily_di
(
    report_date        STRING COMMENT '广告投放日期(yyyy-MM-dd)',
    media_platform     STRING COMMENT '媒体平台，[Google Ads,Apple Search Ads]',
    agent_name         STRING COMMENT '代理商名称',
    account_id         STRING COMMENT '账号ID',
    account_name       STRING COMMENT '账号名称',
    campaign_id        STRING COMMENT '广告系列ID',
    campaign_name      STRING COMMENT '广告系列名称',
    ad_group_id        STRING COMMENT '广告组ID',
    ad_group_name      STRING COMMENT '广告组名称',
    ad_id              STRING COMMENT '广告ID',
    ad_name            STRING COMMENT '广告名称',
    ad_status          STRING COMMENT '投放状态',
    book_cost          decimal(32, 9) COMMENT '账面消耗',
    currency           string COMMENT '币种，如：USD',
    impression_cnt     BIGINT COMMENT '展示数',
    click_cnt          BIGINT COMMENT '点击数',
    landing_page_urls  STRING COMMENT '落地页链接集合,英文逗号拼接',
    ad_conversions_cnt double COMMENT '转化数-截止当前',
    report_type        string COMMENT '拉取的报表类型：ad/ad_group',
    hive_load_time     STRING COMMENT 'hive加载时间'
) COMMENT '广告投放统计明细，每天拉取(report_date)近100天数据，业务主键：ds+media_platform+report_date+campaign_id+ad_group_id+ad_id'
    PARTITIONED BY (ds STRING COMMENT '调度日期（T-1)')
    STORED AS PARQUET;

alter table sahm_ods.ods_sa_ad_report_daily_di add columns (
    country string comment '国家'
) cascade;