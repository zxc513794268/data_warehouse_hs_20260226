-- sr ddl 沙特金融发票报表
DROP TABLE IF EXISTS ads_app_einvoice_client_tax_data_di;
CREATE TABLE ads_app_einvoice_client_tax_data_di
(
    invoice_date                           date        NOT NULL COMMENT "营业日（yyyy-MM-dd）",
    product_type                           varchar(8)  NOT NULL COMMENT "产品类型 1：交易，2：合约，3：转股",
    account_owner_id                       varchar(64) NOT NULL COMMENT "客户账户",
    invoice_id                             varchar(64) NOT NULL COMMENT "发票流水id（产品类型'-'id）",
    correct_flag                           int(11)     NOT NULL COMMENT "发票纠正标识,1：是纠正发票数据,0：不是纠正发票数据",
    product_type_cn                        varchar(8)  NOT NULL COMMENT "产品类型名称：交易、合约、转股",
    fund_account                           varchar(64) NULL COMMENT "资产账户id",
    asset_account_code                     varchar(64) NULL COMMENT "资产账户编号",
    client_id                              varchar(64) NULL COMMENT "客户账户(去首位)",
    stock_code                             varchar(64) NULL COMMENT "股票编码",
    stock_name                             varchar(64) NULL COMMENT "股票名称",
    product_name                           varchar(64) NULL COMMENT "产品名称",
    stock_id                               varchar(64) NULL COMMENT "股票id",
    money_type                             varchar(64) NULL COMMENT "币种",
    exchange_type                          varchar(64) NULL COMMENT "市场",
    trade_platform                         varchar(64) NULL COMMENT "交易平台",
    invoice_type                           varchar(8) NULL COMMENT "1、invoice类型【取值1,普通客户,取值2:机构客户】",
    invoice_serial_number                  varchar(256) NULL COMMENT "2、发票序列号",
    wechat_code                            varchar(2048) NULL COMMENT "4、二维码地址,不提供",
    seller_info                            varchar(256) NULL COMMENT "5、卖家信息",
    vcfc_name                              varchar(256) NULL COMMENT "6、vcfc的公司名称",
    vcfc_address                           varchar(1024) NULL COMMENT "7、vcfc的公司地址",
    seller_vat_number                      varchar(64) NULL COMMENT "8、seller vat number固定值",
    seller_vat_cr                          varchar(64) NULL COMMENT "9、seller vat cr",
    buyer_info                             varchar(64) NULL COMMENT "10、买家信息",
    buyer_name                             varchar(64) NULL COMMENT "11、买家姓名",
    buyer_address                          varchar(256) NULL COMMENT "12、买家地址",
    buyer_vat_cr                           varchar(256) NULL COMMENT "13、buyer vat cr",
    buyer_vat_number                       varchar(256) NULL COMMENT "14、buyer vat number",
    saudi_unit_price_sum                   double NULL COMMENT "16. 沙特市场单价合计",
    record_count                           double NULL COMMENT "17 数量填写1.0",
    saudi_unit_price_sum_total             double NULL COMMENT "18、小计单价合计*数量【16*17】不含增值税",
    vat_rate                               double NULL COMMENT "19、vat费税率 默认15% 书写格式为%15",
    saudi_unit_price_sum_total_vat         double NULL COMMENT "20. 本条记录的vat费用合计 取合单表vat费用的值，沙特市场取farex 数值上=18*19",
    saudi_unit_sum_total_and_sum_total_vat double NULL COMMENT "21，本条合计结果vat费用+小计不含增值税【18+20】",
    all_saudi_unit_price_sum_total         double NULL COMMENT "22、所有记录小计不合增值税合计所有记录的18项合计",
    all_saudi_unit_price_sum_total_vat     double NULL COMMENT "23、所有记录的vat费用合计所有记录的20项合计",
    all_sum_total_and_all_sum_total_vat    double NULL COMMENT "24、所有记录的【vat费用+小计不含增值税】合计数值=22+23"
) ENGINE=OLAP
PRIMARY KEY(invoice_date, product_type, account_owner_id, invoice_id)
COMMENT "沙特金融发票报表"
PARTITION BY RANGE(invoice_date)
(PARTITION p20230101 VALUES [("2023-01-01"), ("2024-01-01")))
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
