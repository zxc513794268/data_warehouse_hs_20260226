CREATE EXTERNAL TABLE `dws_sas_ast_client_fund_inf_di`(
    `init_date`                  STRING        COMMENT  '数据日期'
    ,`client_id`                  STRING        COMMENT  '资金账号'
    ,`fund_account`               STRING        COMMENT  '恒生号'
    ,`purchase_power_flag`        INT           COMMENT  '开通统一购买力标识'
    ,`money_type`                 STRING        COMMENT  '币种'
    ,`current_balance`            DECIMAL(32,9) COMMENT  '当前余额'
    ,`money_out_freeze_amount`    DECIMAL(32,9) COMMENT  '交易冻结'
    ,`law_freeze_asset_balance`   DECIMAL(32,9) COMMENT  '法务冻结'
    ,`other_freeze_asset_balance` DECIMAL(32,9) COMMENT  '其他非交易冻结'
    ,`money_out_today`            DECIMAL(32,9) COMMENT  '今日买入股票出帐累计'
    ,`money_in_today`             DECIMAL(32,9) COMMENT  '今日卖出股票入账累计'
    ,`penalty`                    DECIMAL(32,9) COMMENT  '罚息'
    ,`short_penalty`              DECIMAL(32,9) COMMENT  '沽空利息支出'
    ,`inflated_amount`            DECIMAL(32,9) COMMENT  '虚增金额'
    ,`credit_limit`               DECIMAL(32,9) COMMENT  '透支额度'
    ,`margin_limit`               DECIMAL(32,9) COMMENT  '融资限额'
    ,`credit_limit_expiry_date`   STRING        COMMENT  '透支额度到期日'
    ,`margin_limit_expiry_date`   STRING        COMMENT  '融资限额到期日'
    ,`need_settle_in_from_party`  DECIMAL(32,9) COMMENT  '未交收金额'
    ,`money_holding_balance`      DECIMAL(32,9) COMMENT  '已交收金额'
    ,`cost_fee_today`             DECIMAL(32,9) COMMENT  '当日成本'
    ,`interest_rate_id`           STRING        COMMENT  '利率id'
    ,`settle_t1_amount`           DECIMAL(32,9) COMMENT  'T+1待交收'
    ,`settle_t2_amount`           DECIMAL(32,9) COMMENT  'T+2待交收'
    ,`trade_netting_amount`       DECIMAL(32,9) COMMENT  '交易净金额'
    ,`margin_call`                DECIMAL(32,9) COMMENT  '追保金'
    ,`margin_call_penalty`        DECIMAL(32,9) COMMENT  '追保金含罚息'
    ,`margin_call_unify`          DECIMAL(32,9) COMMENT  '统一追保金'
    ,`margin_call_penalty_unify`  DECIMAL(32,9) COMMENT  '统一追保金含罚息'
    ,`created_time`               TIMESTAMP     COMMENT  '创建时间'
    ,`updated_time`               TIMESTAMP     COMMENT  '更新时间'
    ,`balance_log_date`           STRING        COMMENT  '营业日期'
    ,`from_source_id`             BIGINT        COMMENT  '源表ID'
    ,`account_owner_id`           BIGINT        COMMENT  'bss id'
    ,`verify_md5`                 STRING        COMMENT  'md5校验码'
    ,`flag_bit`                   BIGINT        COMMENT  '位移标记'
    ,`clearing_current_balance`   DECIMAL(32,9) COMMENT  '清算备份的当前余额'
    ,`third_party_buy_power`      DECIMAL(32,9) COMMENT  '第三方购买力'
    ,`base_money_account_id`      BIGINT        COMMENT  '资金号'
    ,`margin_type`                BIGINT        COMMENT  '合约类型'
    ,`margin_contract_id`         BIGINT        COMMENT  '合约编号'
    ,`margin_trade_limit`         DECIMAL(32,9) COMMENT  '融资交易限额'
    ,`margin_status`              INT           COMMENT  '\t\r\n融资状态 正常、履约中 ACTIVE(1),关闭(未解约) RESCIND_APPLY(2),关闭(解约成功) RESCIND_SUCCESS(3),冻结 FROZEN(4),过期OVERDUE(5)'
    ,`nav`                        DECIMAL(32,9) COMMENT  '资产净值'
    ,`nav_int`                    DECIMAL(32,9) COMMENT  '资产净值(int)')
    COMMENT '客户资金表'
    PARTITIONED BY (
        `ds` STRING)
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';


-- 修改日志:
-- 20240828
alter table sahm_dws.dws_sas_ast_client_fund_inf_di ADD COLUMNS (
    `nav`                        DECIMAL(32,9) COMMENT  '资产净值'
    ,`nav_int`                    DECIMAL(32,9) COMMENT  '资产净值(int)'
    );