CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_client_trade_detail_data_di
(
    `init_date`        STRING COMMENT '数据日期',
    `member_id`        STRING COMMENT '用户id',
    `client_id`        STRING COMMENT '客户账户',
    `fund_account`     STRING COMMENT '资金账户',
    `money_type`       STRING COMMENT '币种',
    `exchange_type`    STRING COMMENT '交易市场',
    `sahm_no`          STRING COMMENT 'sahm_id',
    `trade_date`       STRING COMMENT '交易日期',
    `entrust_way`      STRING COMMENT '委托方式',
    `entrust_bs`       STRING COMMENT '买卖方向',
    `stock_code`       STRING COMMENT '股票代码',
    `security_code`    STRING COMMENT '股票代码2',
    `stock_name`       STRING COMMENT '股票名称',
    `stock_name_en`    STRING COMMENT '股票名称英文',
    `stock_name_short` STRING COMMENT '股票名称简称,也称交易名称',
    `stock_type`       STRING COMMENT '股票类型/品种',
    `stock_plate`      STRING COMMENT '股票所属板块',
    `deri_stock_code`  STRING COMMENT '衍生品或期权对标正股',
    `contract_size`    BIGINT COMMENT '期权合约张数',
    `trade_balance`    DECIMAL(32, 9) COMMENT '交易金额',
    `trade_amount`     DECIMAL(32, 9) COMMENT '交易股数',
    `trade_cnt`        BIGINT COMMENT '交易笔数',
    `session_type`     BIGINT COMMENT '是否暗盘交易',
    `fare0`            DECIMAL(32, 9) COMMENT '佣金',
    `fare1`            DECIMAL(32, 9) COMMENT '印花税',
    `fare2`            DECIMAL(32, 9) COMMENT '交易费',
    `fare3`            DECIMAL(32, 9) COMMENT '交易征费',
    `fare4`            DECIMAL(32, 9) COMMENT '待用1',
    `fare5`            DECIMAL(32, 9) COMMENT '待用2',
    `fare6`            DECIMAL(32, 9) COMMENT '待用3',
    `fare7`            DECIMAL(32, 9) COMMENT '待用4',
    `fare8`            DECIMAL(32, 9) COMMENT '待用5',
    `fare9`            DECIMAL(32, 9) COMMENT '待用6',
    `fare10`           DECIMAL(32, 9) COMMENT '待用6',
    `farex`            DECIMAL(32, 9) COMMENT '结算费',
    `status`           INT COMMENT '状态',
    `created_by`       STRING COMMENT '创建人',
    `updated_by`       STRING COMMENT '更新人',
    `created_time`     TIMESTAMP COMMENT '创建时间',
    `updated_time`     TIMESTAMP COMMENT '更新时间',
    product_type       INT COMMENT "产品类型（0: 默认，1:股票期权，2：指数期权，3：期货期权）"
)
    PARTITIONED BY (
        `ds` STRING)
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
    LOCATION
        's3a://sa-hs-onedata-feature/batch/sahm_ads/ads_sa_data_client_trade_detail_data_di';
