USE sahm_ads;

DROP TABLE IF EXISTS ads_sa_data_mkt_coupon_usage_detail_di;

CREATE TABLE ads_sa_data_mkt_coupon_usage_detail_di
(
    `init_date`                         DATE COMMENT "发放日期",
    `member_id`                         BIGINT COMMENT "member_id[hs_core member表记录id]",
    `id`                                BIGINT COMMENT "记录id",
    `coupon_template_id`                BIGINT COMMENT "卡券id [coupon_template表记录id]",
    `activity_id`                       BIGINT COMMENT "活动id",
    `mission_set_id`                    BIGINT COMMENT "任务集id",
    `exchange_type`                     VARCHAR(8) COMMENT "市场",
    `hs_no`                             BIGINT COMMENT "用户账号[hs_core member表hs_no]",
    `market_type`                       TINYINT COMMENT "市场类型 [0:全部市场 1:港股 2:美股 3:A股 4:沙股]",
    `coupon_type`                       TINYINT COMMENT "卡券类型 [1:佣金折扣卡 2:行情卡 3: 股票卡](coupon_template表 type)",
    `effective_way`                     TINYINT COMMENT "生效方式[0: 手动生效 1:自动生效]",
    `status`                            TINYINT COMMENT "使用状态 [0:作废 1:未兑换 2:兑换中 3:已兑换 4:已失效]",
    `begin_time`                        VARCHAR(50) COMMENT "用户卡券有效期-开始时间",
    `end_time`                          VARCHAR(50) COMMENT "用户卡券有效期-结束时间",
    `activated`                         TINYINT COMMENT "用户卡券是否激活",
    `activated_time`                    VARCHAR(50) COMMENT "用户卡券激活时间",
    `delay_days`                        INT COMMENT "延迟生效天数",
    `source_type`                       INT COMMENT "来源类型 [0:活动系统发放 1:活动人工补发]",
    `source_id`                         BIGINT COMMENT "来源id业务方调用必传各自业务id",
    `mission_set_expired`               INT COMMENT "任务集是否失效",
    `exchanged_time`                    VARCHAR(50) COMMENT "兑换时间",
    `credited`                          TINYINT COMMENT "兑换是否已到账[0:否 1:是]",
    `arrival_time`                      VARCHAR(50) COMMENT "到账时间",
    `remark`                            VARCHAR(1000) COMMENT "备注[后台使用作废功能一定要有备注]",
    `exchange_stock_code`               VARCHAR(50) COMMENT "兑换股票代码 (冗余字段)",
    `coupon_template_name`              VARCHAR(500) COMMENT "卡卷名称",
    `mission_set_name`                  VARCHAR(500) COMMENT "任务集名称",
    `ori_created_time`                  DATETIME COMMENT "数据创建时间（源表）",
    `ori_updated_time`                  DATETIME COMMENT "源表更新时间（源表）",
    `first_facilitate_trade_status`     TINYINT COMMENT "是否促首交易：1-是，0-否",
    `first_facilitate_trade_balance`    DECIMAL(32, 9) COMMENT "促首交易金额",
    `first_facilitate_trade_income`     DECIMAL(32, 9) COMMENT "促首交易收入",
    `first_facilitate_trade_commission` DECIMAL(32, 9) COMMENT "促首交易佣金",
    `facilitate_trade_status`           TINYINT COMMENT "是否促交易：1-是，0-否",
    `facilitate_trade_balance`          DECIMAL(32, 9) COMMENT "促交易金额",
    `facilitate_trade_income`           DECIMAL(32, 9) COMMENT "促交易收入",
    `facilitate_trade_commission`       DECIMAL(32, 9) COMMENT "促交易佣金",
    `facilitate_trade_balance_30d`      DECIMAL(32, 9) COMMENT "促交易金额30天内",
    `facilitate_trade_income_30d`       DECIMAL(32, 9) COMMENT "促交易收入30天内",
    `facilitate_trade_commission_30d`   DECIMAL(32, 9) COMMENT "促交易佣金30天内",
    `created_time`                      DATETIME COMMENT "创建时间"
) ENGINE=OLAP
PRIMARY KEY(init_date, member_id, id)
COMMENT "沙特data-卡券消耗查询看板"
PARTITION BY RANGE(init_date)
(
	START ("2024-01-01") END ("2025-09-01") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(id) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "3",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "3",
    "enable_persistent_index" = "true"
);