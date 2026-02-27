CREATE TABLE `sahm_ads`.`ads_sa_data_member_appsflyer_di` (
     `init_date`         DATE          COMMENT  '数据日期(也是事件日期)'
    ,`channel_id`        BIGINT        COMMENT  '渠道id'
    ,`ad_event`          TINYINT       COMMENT  '事件类型:0-激活，1-注册，2-首开户，4-首入资，41-入资,5-交易'
    ,`appsflyer_id`      varchar(200)  COMMENT  'appsflyerID'
    ,`member_id`         BIGINT        COMMENT  '用户ID(激活事件为空)'
    ,`is_new_user`       TINYINT       COMMENT  '是否新户(是否当日注册用户):1-是/0-否'
    ,`ad_partner`        varchar(200)  COMMENT  'media_source'
    ,`ad_campaign`       varchar(200)  COMMENT  'campaign'
    ,`ad_agency`         varchar(200)  COMMENT  'partner'
    ,`ad_campaign_id`    varchar(200)  COMMENT  'campaign_id'
    ,`ad_time`           DATETIME      COMMENT  '事件时间'
    ,`ad_balance`        decimal(32,9) COMMENT  '事件金额(USD)'
    ,`created_by`        varchar(20)   COMMENT  '创建人'
    ,`updated_by`        varchar(20)   COMMENT  '更新人'
    ,`created_time`      DATETIME      COMMENT  '创建时间'
    ,`updated_time`      DATETIME      COMMENT  '更新时间'
    ,`network_account_id` varchar(200) COMMENT '网络账号ID：广告主在广告平台的账号ID（用于关联后台数据）'
    ,`country_code` varchar(200) COMMENT 'ISO 3166 (alpha-2)中的国家代码，如US、CN'
    ,`adset_id` varchar(1000) '广告组id'
) ENGINE=OLAP
DUPLICATE KEY(`init_date`,`channel_id`)
COMMENT "Data展业报表--AF广告数据"
PARTITION BY RANGE(`init_date`)(
    START ("2023-01-01") END ("2024-06-18") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(init_date) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p"
);
