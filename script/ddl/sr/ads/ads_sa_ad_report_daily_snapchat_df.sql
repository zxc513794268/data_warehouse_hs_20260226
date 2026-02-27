CREATE TABLE `sahm_ads`.`ads_sa_ad_report_daily_snapchat_df` (
     `init_date`         DATE         COMMENT  '数据日期(也是事件日期)'
    ,`channel_id`        BIGINT         COMMENT  '渠道id'
	,`unique_id` varchar(200) COMMENT  '广告的唯一标识'
    ,`media_platform`    varchar(200)         COMMENT  '媒体平台 media_source'
    ,`account_id` varchar(200) COMMENT '账号ID'
    ,`account_name` varchar(200) COMMENT '账号名称'
    ,`ad_group_id` varchar(200) COMMENT '广告组ID'
    ,`ad_group_name` varchar(200) COMMENT '广告组名称'
    ,`ad_id` varchar(200) COMMENT '广告ID'
    ,`ad_name` varchar(200) COMMENT '广告名称'
    ,`ad_status` varchar(200) COMMENT '投放状态'
    ,`landing_page_urls` varchar(200) COMMENT '落地页链接集合,英文逗号拼接'
    ,`agent_name`        varchar(200)         COMMENT  '代理商名称 partner'
    ,`campaign_id`       varchar(200)         COMMENT  '广告系列ID'
    ,`campaign_name`     varchar(200)         COMMENT  '广告系列名称'
    ,`book_cost`         decimal(32,9)   COMMENT  '账面消耗'
    ,`impression_cnt`    BIGINT   COMMENT  '展示数'
    ,`click_cnt`         BIGINT   COMMENT  '点击数'
    ,`ad_conversions_cnt`     BIGINT         COMMENT  '转化数-当日'
    ,`ad_conversions_cnt_weekend` BIGINT COMMENT '转化数-截止当周'
    ,`ad_conversions_cnt_monthend` BIGINT COMMENT '转化数-截止月底'
    ,`ad_conversions_cnt_current` BIGINT COMMENT '转化数-截止至今'
    ,`report_date` varchar(20) COMMENT '投放明细数据原始日期(yyyy-MM-dd)'
    ,`ad_type` varchar(200) COMMENT '广告类型,例如google sem'
    ,`created_time`      DATETIME      COMMENT  '创建时间'
    ,`updated_time`      DATETIME      COMMENT  '更新时间'
    ,`country_code` VARCHAR(200)  COMMENT '国家代码'
) ENGINE=OLAP
DUPLICATE KEY(`init_date`,`channel_id`)
COMMENT "Data展业报表--ad广告投放统计明细表_snapchat"
PARTITION BY RANGE(`init_date`)(
 START ("2023-10-01") END ("2025-09-15") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(init_date) BUCKETS 3
PROPERTIES(
 "dynamic_partition.enable" = "true",
 "dynamic_partition.time_unit" = "DAY",
 "dynamic_partition.end" = "5",
 "dynamic_partition.prefix" = "p",
 "enable_persistent_index" = "true"
);
