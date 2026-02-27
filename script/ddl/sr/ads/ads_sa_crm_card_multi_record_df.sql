CREATE  TABLE IF NOT EXISTS `sahm_ads`.`ads_sa_crm_card_multi_record_df`(
     id                                       BIGINT         COMMENT  '记录id'
    ,card_no                                  varchar(100)   COMMENT  '银行账号'
    ,member_id                                varchar(30)    COMMENT  '用户ID'
    ,sahm_id                                  varchar(30)    COMMENT  '华盛号(hs_no)'
    ,region_code                              varchar(10)    COMMENT  '银行地区'
    ,bank_name_sa                             varchar(300)   COMMENT  '阿语银行名称'
    ,bank_name_en                             varchar(300)   COMMENT  '英语银行名称'
    ,branch_bank_name                         varchar(200)   COMMENT  '支行名称'
    ,bank_type                                VARCHAR(10)    COMMENT  '银行类型'
    ,money_type                               VARCHAR(10)    COMMENT  '币种:USD/SAR/USD&SAR'
    ,account_name_en                          varchar(200)   COMMENT  '账户英语姓名'
    ,account_name_sa                          varchar(200)   COMMENT  '账户阿语姓名(暂无)'
    ,user_name_en                             varchar(300)   COMMENT  '客户英语姓名'
    ,user_name_sa                             varchar(300)   COMMENT  '客户阿语姓名'
    ,lean_status                              TINYINT        COMMENT  'lean是否匹配成功：1-是/0-否/2-异常'
    ,business_type                            TINYINT    COMMENT  '业务类型:1-入金/2-出金/3-银行到账管理'
    ,record_status                            TINYINT    COMMENT  '记录状态:0-待处理/1-处理中/2-已处理'
    ,enforce_status                           TINYINT    COMMENT  '是否强制执行:1-Yes/0-No'
    ,created_date                             DATETIME       COMMENT  '业务记录创建时间'
    ,created_by                               varchar(50)    COMMENT  '创建人'
    ,updated_by                               varchar(50)    COMMENT  '更新人'
    ,created_time                             DATETIME       COMMENT  '创建时间'
    ,updated_time                             DATETIME       COMMENT  '更新时间'
)ENGINE=OLAP
DUPLICATE KEY(`id`,`card_no`)
COMMENT "pay账户--同卡多人业务记录数据"
DISTRIBUTED BY HASH(`id`) BUCKETS 3
PROPERTIES("replication_num" = "3","in_memory" = "false","storage_format" = "DEFAULT");