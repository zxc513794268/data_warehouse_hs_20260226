CREATE TABLE IF NOT EXISTS `sahm_ads`.`ads_sa_crm_card_multi_binding_df` (

    member_id                                BIGINT         COMMENT  '用户ID'
    ,card_no                                  varchar(100)   COMMENT  '银行账号'
    ,id                                       BIGINT         COMMENT  'id'
    ,sahm_id                                  BIGINT         COMMENT  '华盛号(hs_no)'
    ,region_code                              varchar(10)    COMMENT  '银行地区'
    ,bank_name_sa                             varchar(300)   COMMENT  '阿语银行名称'
    ,bank_name_en                             varchar(300)   COMMENT  '英语银行名称'
    ,branch_bank_name                         varchar(200)   COMMENT  '支行名称'
    ,money_type                               varchar(10)    COMMENT  '币种:USD/SAR/USD&SAR'
    ,account_name_en                          varchar(200)   COMMENT  '账户英语姓名'
    ,account_name_sa                          varchar(200)   COMMENT  '账户阿语姓名(暂无)'
    ,user_name_en                             varchar(300)   COMMENT  '客户英语姓名'
    ,user_name_sa                             varchar(300)   COMMENT  '客户阿语姓名'
    ,lean_status                              TINYINT    COMMENT  'lean匹配状况：1-是/0-否/2-异常/无匹配为null'
    ,deposit_record	                          TINYINT    COMMENT  '入金记录：1-成功入金/0-未成功入金'
    ,withdraw_record		                  TINYINT    COMMENT  '出金记录：1-成功出金/0-未成功出金'
    ,bank_type                                VARCHAR(10)    COMMENT  '银行类型'
    ,bank_info_id                             INT            COMMENT  '标准银行'
    ,bank_bic                                 VARCHAR(20)    COMMENT  'swift code'
    ,swift_code                               VARCHAR(200)   COMMENT  'swift编码'
    ,payee_address                            VARCHAR(150)    COMMENT  '收款人地址'
    ,bank_address                             VARCHAR(200)   COMMENT  '开户行地址'
    ,created_by                               varchar(50)    COMMENT  '创建人'
    ,updated_by                               varchar(50)    COMMENT  '更新人'
    ,created_time                             DATETIME       COMMENT  '创建时间'
    ,updated_time                             DATETIME       COMMENT  '更新时间'
)ENGINE=OLAP
PRIMARY KEY(`member_id`,`card_no`)
COMMENT "pay账户多客户绑定银行卡数据"
DISTRIBUTED BY HASH(`member_id`) BUCKETS 3
PROPERTIES("replication_num" = "3","in_memory" = "false","storage_format" = "DEFAULT");