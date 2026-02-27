--@author:   junpeng.quan
--@time:     2024/9/2 14:53
--@version:  1.0.0
--@desc:     沙特融资及费用详情
--@modify:   

USE sahm_dws;

DROP TABLE IF EXISTS dws_sas_ast_client_margin_contract_fee_di;

CREATE EXTERNAL TABLE `dws_sas_ast_client_margin_contract_fee_di`
(
    `margin_contract_id`           STRING COMMENT '合约id',
    `account_owner_id`             STRING COMMENT 'bss客户id',
    `client_id`                    STRING COMMENT '客户id',
    `member_id`                    STRING COMMENT '用户id',
    `fund_account`                 STRING COMMENT '资金账号',
    `margin_type`                  INT COMMENT '融资类型',
    `margin_status`                INT COMMENT '融资状态',
    `money_type`                   STRING COMMENT '币种',
    `margin_trade_limit`           DECIMAL(32, 9) COMMENT '融资交易额度',
    `exempt_commission_flag`       INT COMMENT '免佣标记 仅佣金',
    `pay_type`                     INT COMMENT '付款方式 ',
    `fee_amount`                   DECIMAL(32, 9) COMMENT '费用',
    `vat_fee_amount`               DECIMAL(32, 9) COMMENT 'vat费用',
    `stock_margin_amount`          DECIMAL(32, 9) COMMENT '股票融资额度',
    `cash_margin_amount`           DECIMAL(32, 9) COMMENT '现金融资额度',
    `margin_start_date`            STRING COMMENT '合约开始日期',
    `margin_end_date`              STRING COMMENT '合约结束日期',
    `margin_rescind_date`          STRING COMMENT '合约解除日期',
    `next_deduct_fee_date`         STRING COMMENT '下个扣费日',
    `fee_paid`                     DECIMAL(32, 9) COMMENT '费用累计已付',
    `vat_fee_paid`                 DECIMAL(32, 9) COMMENT 'vat累计已付',
    `total_accrual_amount`         DECIMAL(32, 9) COMMENT '总计提金额',
    `margin_contract_feelog_id`    STRING COMMENT 'margin_contract_feelog_id',
    `used_days`                    INT COMMENT '使用天数',
    `charging_days`                INT COMMENT '计费天数',
    `charge_time`                  STRING COMMENT '扣款时间',
    `charge_status`                STRING COMMENT '扣款状态',
    `deduct_fee_date`              STRING COMMENT '扣费时间',
    `created_by`                   STRING COMMENT '创建人',
    `updated_by`                   STRING COMMENT '更新人',
    `created_time`                 TIMESTAMP COMMENT '创建时间',
    `updated_time`                 TIMESTAMP COMMENT '更新时间',
    `natural_start_time`           STRING COMMENT '生效自然时间',
    `natural_end_time`             STRING COMMENT '关闭自然时间',
    `trade_start_date`             STRING COMMENT '生效交易日',
    `trade_end_date`               STRING COMMENT '关闭交易日',
    `close_reason_desc`            STRING COMMENT '关闭原因描述',
    `mura_management_fee`          DECIMAL(32, 9) COMMENT 'murabaha manage 费用',
    `mura_management_fee_vat`      DECIMAL(32, 9) COMMENT 'murabaha manage vat 费用',
    `mura_profit_interest_fee`     DECIMAL(32, 9) COMMENT 'murabaha profit INTerest费用',
    `mura_profit_interest_fee_vat` DECIMAL(32, 9) COMMENT 'murabaha profit INTerest vat费用',
    `mura_type`                    INT COMMENT 'murabaha 借券额度/借券',
    `mura_original_stock_code`     STRING COMMENT 'murabaha 原始股票代码',
    `mura_max_allow_price`         DECIMAL(32, 9) COMMENT 'murabaha 客户愿意接受的最高价格',
    `facade_margin_flag`           INT COMMENT '伪融资标志：0 关闭；1开启',
    `close_reason_code`            STRING COMMENT '关闭原因编码',
    `special_margin_account_flag`  INT COMMENT '是否孖展业务专用资金账户标记：0是（默认）；1 否',
    `order_info`                   ARRAY<STRING> COMMENT '合约对应订单信息(json)'
)
    COMMENT '沙特融资及费用详情'
    PARTITIONED BY (
        `ds` STRING)
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';