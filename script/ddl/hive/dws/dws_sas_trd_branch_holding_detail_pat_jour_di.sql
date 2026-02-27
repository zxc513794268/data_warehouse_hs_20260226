CREATE EXTERNAL TABLE IF NOT EXISTS `sahm_dws`.`dws_sas_trd_branch_holding_detail_pat_jour_di`(
 `id`                         STRING         COMMENT  '主键id'
,`init_date`                  STRING         COMMENT  '初始化日期'
,`client_id`                  STRING         COMMENT  '客户ID'
,`fund_account`               STRING         COMMENT  '资金账号'
,`exchange_type`              STRING         COMMENT  '市场映射值'
,`currency`                   STRING         COMMENT  '币种映射值'
,`trade_date`                 STRING         COMMENT  '交易日期'
,`from_source_id`             STRING         COMMENT  '源ID'
,`account_owner_id`           STRING         COMMENT  '客户账号'
,`asset_account_id`           STRING         COMMENT  '资产账号'
,`market`                     BIGINT         COMMENT  '市场'
,`stock_id`                   STRING         COMMENT  '股票ID'
,`stock_code`                 STRING         COMMENT  '股票代码'
,`stock_name`                 STRING         COMMENT  '股票名称'
,`custodian_id`               STRING         COMMENT  '托管商ID'
,`custodian_name`             STRING         COMMENT  '托管商姓名'
,`branch_id`                  STRING         COMMENT  '子仓ID'
,`branch_name`                STRING         COMMENT  '子仓名称'
,`register_type`              BIGINT         COMMENT  '注册类型'
,`settle_quantity`            DECIMAL(32,9)  COMMENT  '结算数量'
,`settle_t1_quantity`         DECIMAL(32,9)  COMMENT  'T+1结算数量'
,`settle_t2_quantity`         DECIMAL(32,9)  COMMENT  'T+2结算数量'
,`settle_tn_quantity`         DECIMAL(32,9)  COMMENT  'T+n结算数量'
,`settle_overdue_quantity`    DECIMAL(32,9)  COMMENT  '逾期结算数量'
,`verify_md5`                 STRING         COMMENT  'MD5认证'
,`flag_bit`                   BIGINT         COMMENT  'flag_bit'
,`features`                   STRING         COMMENT  'json字段'
,`create_time_utc`            STRING         COMMENT  '创建时间'
,`update_time_utc`            STRING         COMMENT  '更新时间'
,`money_type`                 BIGINT         COMMENT  '币种'
,`balance_log_date`           STRING         COMMENT  '营业日'
,`load_time`                  STRING         COMMENT  '加载时间'
,`source_sys_ident`           STRING         COMMENT  ''
,`source_inst`                STRING         COMMENT  ''
,`source_eng_tab_name`        STRING         COMMENT  '')
PARTITIONED BY (
    `ds` STRING)
ROW FORMAT SERDE
    'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
    'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
    'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
    's3a://sa-hs-onedata-uat/batch/sahm_dws/dws_sas_trd_branch_holding_detail_pat_jour_di';
