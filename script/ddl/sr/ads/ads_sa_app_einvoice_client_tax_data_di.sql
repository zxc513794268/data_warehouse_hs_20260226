CREATE TABLE sahm_ads.ads_sa_app_einvoice_client_tax_data_di
(
    invoice_date                           DATE         NOT NULL COMMENT "营业日（yyyy-MM-dd）",
    product_type                           VARCHAR(8)   NOT NULL COMMENT "产品类型 1：交易，2：合约，3：转股",
    account_owner_id                       VARCHAR(64)  NOT NULL COMMENT "客户账户",
    invoice_id                             VARCHAR(64)  NOT NULL COMMENT "发票流水id（产品类型'-'id）",
    correct_flag                           INT(11)      NOT NULL COMMENT "发票纠正标识,1：是纠正发票数据,0：不是纠正发票数据",
    product_type_cn                        VARCHAR(512) NOT NULL COMMENT "产品类型名称：交易、合约、转股",
    fund_account                           VARCHAR(64) NULL COMMENT "资产账户id",
    asset_account_code                     VARCHAR(64) NULL COMMENT "资产账户编号",
    client_id                              VARCHAR(64) NULL COMMENT "客户账户(去首位)",
    stock_code                             VARCHAR(64) NULL COMMENT "股票编码",
    stock_name                             VARCHAR(256) NULL COMMENT "股票名称",
    product_name                           VARCHAR(512) NULL COMMENT "产品名称",
    product_name_sa                        VARCHAR(512) COMMENT '产品名称(沙文)',
    stock_id                               VARCHAR(64) NULL COMMENT "股票id",
    money_type                             VARCHAR(64) NULL COMMENT "币种",
    exchange_type                          VARCHAR(64) NULL COMMENT "市场",
    trade_platform                         VARCHAR(64) NULL COMMENT "交易平台",
    invoice_type                           VARCHAR(8) NULL COMMENT "1、invoice类型【取值1,普通客户,取值2:机构客户】",
    invoice_serial_number                  VARCHAR(256) NULL COMMENT "2、发票序列号",
    wechat_code                            VARCHAR(2048) NULL COMMENT "4、二维码地址,不提供",
    seller_info                            VARCHAR(256) NULL COMMENT "5、卖家信息",
    vcfc_name                              VARCHAR(256) NULL COMMENT "6、vcfc的公司名称",
    vcfc_address                           VARCHAR(1024) NULL COMMENT "7、vcfc的公司地址",
    seller_vat_number                      VARCHAR(256) COMMENT 'buyer vat number固定值:311272321100003',
    seller_vat_cr                          VARCHAR(256) COMMENT 'seller vat cr固定值:1010774084',
    seller_mobile                          VARCHAR(256) COMMENT '卖家电话，固定值：+966 920007889',
    seller_email                           VARCHAR(256) COMMENT '卖家邮箱，固定值：customer@mail.alsahm.com',
    buyer_info                             VARCHAR(256) NULL COMMENT "10、买家信息",
    buyer_name                             VARCHAR(256) NULL COMMENT "11、买家姓名(沙文)",
    buyer_name_en                          VARCHAR(256) NULL COMMENT "11、买家姓名（英文）",
    buyer_address                          VARCHAR(256) NULL COMMENT "12、买家地址",
    buyer_vat_cr                           VARCHAR(256) NULL COMMENT "13、机构买家Additional Id",
    buyer_vat_number                       VARCHAR(256) NULL COMMENT "14、机构买家增值税号码",
    buyer_id_no                            VARCHAR(256) COMMENT '买家身份证号码',
    buyer_hs_no                            VARCHAR(256) COMMENT '买家华盛号',
    buyer_mobile                           VARCHAR(256) COMMENT '买家手机号',
    buyer_email                            VARCHAR(256) COMMENT '买家邮箱',
    saudi_unit_price_sum                   DECIMAL(32, 9) COMMENT "单价",
    record_count                           DECIMAL(32, 9) COMMENT "数量 默认1.0",
    saudi_unit_price_sum_total             DECIMAL(32, 9) COMMENT "不含税费用",
    vat_rate                               DECIMAL(32, 9) COMMENT "增值税税率 默认15% 书写格式为%15",
    saudi_unit_price_sum_total_vat         DECIMAL(32, 9) COMMENT "增值税",
    saudi_unit_sum_total_and_sum_total_vat DECIMAL(32, 9) COMMENT "含税费用",
    all_saudi_unit_price_sum_total         DECIMAL(32, 9) COMMENT "不含税费用（所有记录）当前置为0",
    all_saudi_unit_price_sum_total_vat     DECIMAL(32, 9) COMMENT "增值税（所有记录）当前置为0",
    all_sum_total_and_all_sum_total_vat    DECIMAL(32, 9) COMMENT "含税费用（所有记录）当前置为0",
    load_data_time                         STRING COMMENT '数据写入hive表时间'
) ENGINE=OLAP
PRIMARY KEY(invoice_date, product_type, account_owner_id, invoice_id)
COMMENT "沙特金融发票报表"
 PARTITION BY RANGE(invoice_date)
(
	START ("2023-01-01") END ("2025-01-30") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(product_type) BUCKETS 3
PROPERTIES (
"replication_num" = "2",
"dynamic_partition.enable" = "true",
"dynamic_partition.time_unit" = "DAY",
"dynamic_partition.time_zone" = "Asia/Shanghai",
"dynamic_partition.start" = "-2147483648",
"dynamic_partition.end" = "5",
"dynamic_partition.prefix" = "p",
"dynamic_partition.buckets" = "2",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);