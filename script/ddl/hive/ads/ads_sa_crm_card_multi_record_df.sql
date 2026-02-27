CREATE EXTERNAL TABLE IF NOT EXISTS `sahm_ads`.`ads_sa_crm_card_multi_record_df`(
    card_no           STRING    COMMENT  '银行账号'
    ,id               INT       COMMENT  '记录id'
    ,member_id        STRING    COMMENT  '用户ID'
    ,sahm_id          STRING    COMMENT  '华盛号(hs_no)'
    ,region_code      STRING    COMMENT  '银行地区'
    ,bank_name_sa     STRING    COMMENT  '阿语银行名称'
    ,bank_name_en     STRING    COMMENT  '英语银行名称'
    ,branch_bank_name STRING    COMMENT  '支行名称'
    ,bank_type        STRING    COMMENT  '银行类型'
    ,money_type       STRING    COMMENT  '币种:USD/SAR/USD&SAR'
    ,account_name_en  STRING    COMMENT  '账户英语姓名'
    ,account_name_sa  STRING    COMMENT  '账户阿语姓名(暂无)'
    ,user_name_en     STRING    COMMENT  '客户英语姓名'
    ,user_name_sa     STRING    COMMENT  '客户阿语姓名'
    ,lean_status      INT       COMMENT  'lean匹配状况：1-是/0-否/2-异常/无匹配为null'
    ,business_type    INT       COMMENT  '业务类型:1-入金/2-出金/3-银行到账管理'
    ,record_status    INT       COMMENT  '记录状态:0-待处理/1-处理中/2-已处理'
    ,enforce_status   INT       COMMENT  '是否强制执行:1-Yes/0-No'
    ,created_date     STRING    COMMENT  '业务记录创建时间'
    ,created_by       STRING    COMMENT  '创建人'
    ,updated_by       STRING    COMMENT  '更新人'
    ,created_time     STRING    COMMENT  '创建时间'
    ,updated_time     STRING    COMMENT  '更新时间'
)
COMMENT 'pay账户--同卡多人业务记录数据'
ROW FORMAT SERDE
'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';