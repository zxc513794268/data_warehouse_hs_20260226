USE sahm_ads;

DROP TABLE IF EXISTS ads_sa_data_mkt_coupon_usage_detail_di;

CREATE EXTERNAL TABLE ads_sa_data_mkt_coupon_usage_detail_di
(
    `init_date`                         STRING COMMENT '卡券发放日期',
    `id`                                BIGINT COMMENT '记录id',
    `exchange_type`                     STRING COMMENT '市场',
    `member_id`                         BIGINT COMMENT 'member_id[hs_core member表记录id]',
    `hs_no`                             STRING COMMENT '用户账号[hs_core member表hs_no]',
    `coupon_template_id`                BIGINT COMMENT '卡券id [coupon_template表记录id]',
    `market_type`                       TINYINT COMMENT '市场类型 [0:全部市场 1:港股 2:美股 3:A股 4:沙股]',
    `coupon_type`                       TINYINT COMMENT '卡券类型 [1:佣金折扣卡 2:行情卡 3: 股票卡](coupon_template表 type)',
    `effective_way`                     TINYINT COMMENT '生效方式[0: 手动生效 1:自动生效]',
    `status`                            TINYINT COMMENT '使用状态 [0:作废 1:未兑换 2:兑换中 3:已兑换 4:已失效]',
    `begin_time`                        STRING COMMENT '用户卡券有效期-开始时间',
    `end_time`                          STRING COMMENT '用户卡券有效期-结束时间',
    `activated`                         TINYINT COMMENT '用户卡券是否激活',
    `activated_time`                    STRING COMMENT '用户卡券激活时间',
    `delay_days`                        INT COMMENT '延迟生效天数',
    `source_type`                       INT COMMENT '来源类型 [0:活动系统发放 1:活动人工补发]',
    `source_id`                         BIGINT COMMENT '来源id业务方调用必传各自业务id',
    `activity_id`                       BIGINT COMMENT '活动id',
    `mission_set_id`                    BIGINT COMMENT '任务集id',
    `mission_set_expired`               INT COMMENT '任务集是否失效',
    `exchanged_time`                    STRING COMMENT '兑换时间',
    `credited`                          TINYINT COMMENT '兑换是否已到账[0:否 1:是]',
    `arrival_time`                      STRING COMMENT '到账时间',
    `remark`                            STRING COMMENT '备注[后台使用作废功能一定要有备注]',
    `exchange_stock_code`               STRING COMMENT '兑换股票代码 (冗余字段)',
    `coupon_template_name`              STRING COMMENT '卡卷名称',
    `mission_set_name`                  STRING COMMENT '任务集名称',
    `ori_created_time`                  TIMESTAMP COMMENT '数据创建时间（源表）',
    `ori_updated_time`                  TIMESTAMP COMMENT '源表更新时间（源表）',
    `first_facilitate_trade_status`     TINYINT COMMENT '是否促首交易：1-是，0-否',
    `first_facilitate_trade_balance`    DECIMAL(32, 9) COMMENT '促首交易金额',
    `first_facilitate_trade_income`     DECIMAL(32, 9) COMMENT '促首交易收入',
    `first_facilitate_trade_commission` DECIMAL(32, 9) COMMENT '促首交易佣金',
    `facilitate_trade_status`           TINYINT COMMENT '是否促交易：1-是，0-否',
    `facilitate_trade_balance`          DECIMAL(32, 9) COMMENT '促交易金额',
    `facilitate_trade_income`           DECIMAL(32, 9) COMMENT '促交易收入',
    `facilitate_trade_commission`       DECIMAL(32, 9) COMMENT '促交易佣金',
    `facilitate_trade_balance_30d`      DECIMAL(32, 9) COMMENT '促交易金额30天内',
    `facilitate_trade_income_30d`       DECIMAL(32, 9) COMMENT '促交易收入30天内',
    `facilitate_trade_commission_30d`   DECIMAL(32, 9) COMMENT '促交易佣金30天内',
    `created_time`                      TIMESTAMP COMMENT '创建时间'
)
    COMMENT '用户卡券表'
    PARTITIONED BY (
        `ds` STRING)
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';