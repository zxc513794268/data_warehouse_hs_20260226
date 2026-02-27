 CREATE EXTERNAL TABLE `sahm_ads.ads_sa_bss_report_active_client_month_di`(
     `init_date`                   STRING    COMMENT  '数据日期'
    ,`report_month`                INT       COMMENT  '数据月份:yyyyMM'
    ,`begin_date`                  STRING    COMMENT  '月第一个营业日期'
    ,`end_date`                    STRING    COMMENT  '月最后一个营业日期'
    ,`client_ac`                   STRING    COMMENT  '客户号-资金账号'
    ,`account_owner_id`            STRING    COMMENT  '客户号'
    ,`fund_account`                STRING    COMMENT  '资金账号'
    ,`client_name`                 STRING    COMMENT  '客户名称(沙文/中文)'
    ,`english_name`                STRING    COMMENT  '英文名'
    ,`money_account_category`      STRING    COMMENT  '账户类型'
    ,`org_flag`                    STRING    COMMENT  '客户类型'
    ,`account_type`                STRING    COMMENT  '报表账户类型:C/M/Comp/House'
    ,`with_balance`                STRING    COMMENT  '是否有现金:Y-是
    ,`with_stock_on_hand`          STRING    COMMENT  '是否有证券:Y-是
    ,`with_cash_movement`          STRING    COMMENT  '是否有资金变动:Y-是
    ,`with_stock_movement`         STRING    COMMENT  '是否有证券变动:Y-是
    ,`cash_account_count`          INT       COMMENT  'cash月统计数量'
    ,`margin_account_count`        INT       COMMENT  'margin月统计数量'
    ,`comprehensive_account_count` INT       COMMENT  'comp月统计数量'
    ,`house_account_count`         INT       COMMENT  'House月统计数量'
    ,`total_account_count`         INT       COMMENT  'total月统计数量'
    ,`created_by`                  STRING    COMMENT  '创建人'
    ,`updated_by`                  STRING    COMMENT  '更新人'
    ,`created_time`                timestamp COMMENT  '创建时间'
    ,`updated_time`                timestamp COMMENT  '更新时间')
    ,`ds`                          STRING    COMMENT  '月份：yyyy-MM')
ROW FORMAT SERDE
'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
's3://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_active_client_month_di';