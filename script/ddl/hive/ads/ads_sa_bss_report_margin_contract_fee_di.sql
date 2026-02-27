-- SET hive.stats.autogather=false; 测试环境使用
CREATE EXTERNAL TABLE sahm_ads.ads_sa_bss_report_margin_contract_fee_di
(
    account_owner_id             string COMMENT 'bss客户id',
    fund_account                 string COMMENT '资金号',
    client_name                  string COMMENT '客户姓名',
    margin_type                  string COMMENT '融资类型(Free Margin,Murabaha,Free Margin Trading)',
    mura_type                    string COMMENT 'murabaha类型（借券额度:Finance/借券:Ticket）',
    margin_contract_id           string COMMENT '融资合约号',
    margin_status                string COMMENT '融资状态,括号中依次为code、中文描述、英文描述； PRE_NORMAL(1,"创建","Create"), NORMAL(2,"正常","Normal"), FROZEN(3,"已冻结","Frozen"), PRE_CLOSED(4,"待关闭（通过CRM审核，待日切后关闭）","Closed(Reviewed and waiting to take effect)"), CLOSED(5, "已关闭","Closed"), OVERDUE(6,"已过期","Expired"), ABORT(7,"终止","Terminated"), APPLY_CLOSED(8,"关闭审核中","Closing Under Reivew") ;',
    pay_type                     string COMMENT '付款方式,MONTHLY PAYMENT(1: "月付"), DUE PAYMENT(2: "到期付"), ONE TIME PAYMENT(3: "一次性现付")',
    margin_start_date            string COMMENT '合约开始日期,格式：yyyMMdd',
    margin_end_date              string COMMENT '合约结束日期,格式：yyyMMdd',
    margin_rescind_date          string COMMENT '合约实际结束日期,格式：yyyMMdd',
    money_type                   string COMMENT '币种',
    mura_original_stock_code     string COMMENT 'murabaha 原始股票代码',
    stock_name                   string COMMENT '股票名称',
    stock_quantity               decimal(32, 9) COMMENT 'murabaha借券模式下股票数量',
    trade_amount                 decimal(32, 9) COMMENT 'murabaha借券模式下交易金额',
    principal_amount             decimal(32, 9) COMMENT '融资借款额',
    fee_amount                   decimal(32, 9) COMMENT '合约月费',
    vat_fee_amount               decimal(32, 9) COMMENT '合约月费-VAT',
    mura_management_fee          decimal(32, 9) COMMENT 'murabaha manage 费用',
    mura_management_fee_vat      decimal(32, 9) COMMENT 'murabaha manage vat 费用',
    mura_profit_interest_fee     decimal(32, 9) COMMENT 'murabaha profit interest 费用',
    mura_profit_interest_fee_vat decimal(32, 9) COMMENT 'murabaha profit interest vat 费用',
    created_time                 string COMMENT 'hive表数据写入时间'
)
    COMMENT '融资合约204报表，全量分区表，业务主键：margin_contract_id+ds'
    PARTITIONED BY (ds string COMMENT '分区日期')
    STORED AS PARQUET;