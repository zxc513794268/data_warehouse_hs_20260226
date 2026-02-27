-- 发票纠正用户基础信息表
DROP TABLE IF EXISTS sahm_dim.dim_sa_app_einvoice_user_redo_di;
CREATE EXTERNAL TABLE sahm_dim.dim_sa_app_einvoice_user_redo_di
(
    asset_account_id string COMMENT '资产账号',
    account_source   string COMMENT '账号来源（原单、改单后）',
    msg_status       int COMMENT '消息处理状态，0：未开始；1：正在处理；9：完成',
    entrust_id       string COMMENT '委托ID',
    client_id        string COMMENT '客户ID',
    bss_id           string COMMENT '客户账号',
    balance_log_date string COMMENT '营业日'
) COMMENT '发票纠正用户基础信息表'
    PARTITIONED BY ( ds string COMMENT '营业日')
    STORED AS PARQUET;