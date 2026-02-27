CREATE TABLE sahm_dws.dws_sas_ast_client_fund_inf_di
(
    init_date                  date COMMENT '数据日期',
    client_id                  string COMMENT '资金账号',
    fund_account               string COMMENT '恒生号',
    money_type                 string COMMENT '币种',
    purchase_power_flag        int COMMENT '开通统一购买力标识',
    current_balance            decimal(32, 9) COMMENT '当前余额',
    money_out_freeze_amount    decimal(32, 9) COMMENT '交易冻结',
    law_freeze_asset_balance   decimal(32, 9) COMMENT '法务冻结',
    other_freeze_asset_balance decimal(32, 9) COMMENT '其他非交易冻结',
    money_out_today            decimal(32, 9) COMMENT '今日买入股票出帐累计',
    money_in_today             decimal(32, 9) COMMENT '今日卖出股票入账累计',
    penalty                    decimal(32, 9) COMMENT '罚息',
    short_penalty              decimal(32, 9) COMMENT '沽空利息支出',
    inflated_amount            decimal(32, 9) COMMENT '虚增金额',
    credit_limit               decimal(32, 9) COMMENT '透支额度',
    margin_limit               decimal(32, 9) COMMENT '融资限额',
    credit_limit_expiry_date   string COMMENT '透支额度到期日',
    margin_limit_expiry_date   string COMMENT '融资限额到期日',
    need_settle_in_from_party  decimal(32, 9) COMMENT '未交收金额',
    money_holding_balance      decimal(32, 9) COMMENT '已交收金额',
    cost_fee_today             decimal(32, 9) COMMENT '当日成本',
    interest_rate_id           string COMMENT '利率id',
    settle_t1_amount           decimal(32, 9) COMMENT 'T+1待交收',
    settle_t2_amount           decimal(32, 9) COMMENT 'T+2待交收',
    trade_netting_amount       decimal(32, 9) COMMENT '交易净金额',
    margin_call                decimal(32, 9) COMMENT '追保金',
    margin_call_penalty        decimal(32, 9) COMMENT '追保金含罚息',
    margin_call_unify          decimal(32, 9) COMMENT '统一追保金',
    margin_call_penalty_unify  decimal(32, 9) COMMENT '统一追保金含罚息',
    created_time               string COMMENT '创建时间',
    updated_time               string COMMENT '更新时间',
    balance_log_date           string COMMENT '营业日期',
    from_source_id             bigint COMMENT '源表ID',
    account_owner_id           bigint COMMENT 'bss id',
    verify_md5                 string COMMENT 'md5校验码',
    flag_bit                   bigint COMMENT '位移标记',
    clearing_current_balance   decimal(32, 9) COMMENT '清算备份的当前余额',
    third_party_buy_power      decimal(32, 9) COMMENT '第三方购买力',
    base_money_account_id      bigint COMMENT '资金号',
    margin_type                bigint COMMENT '合约类型',
    margin_contract_id         bigint COMMENT '合约编号',
    margin_trade_limit         decimal(32, 9) COMMENT '融资交易限额',
    margin_status              int COMMENT '\t\r\n融资状态 正常、履约中 ACTIVE(1),关闭(未解约) RESCIND_APPLY(2),关闭(解约成功) RESCIND_SUCCESS(3),冻结 FROZEN(4),过期OVERDUE(5)',
    nav                        decimal(32, 9) COMMENT '资产净值',
    nav_int                    decimal(32, 9) COMMENT '资产净值(int)',
    ds                         string COMMENT 'hive分区日期'
) ENGINE=OLAP
    DUPLICATE KEY(init_date,client_id,fund_account,money_type)
COMMENT "客户资金表"
    PARTITION BY RANGE(init_date)
(
	START ("2024-01-01") END ("2024-11-01") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(money_type) BUCKETS 3
PROPERTIES (
	"replication_num" = "3",
	"dynamic_partition.enable" = "true",
	"dynamic_partition.time_unit" = "DAY",
	"dynamic_partition.time_zone" = "Asia/Riyadh",
	"dynamic_partition.start" = "-2147483648",
	"dynamic_partition.end" = "5",
	"dynamic_partition.prefix" = "p",
	"dynamic_partition.buckets" = "3",
	"in_memory" = "false",
	"storage_format" = "DEFAULT",
	"enable_persistent_index" = "false",
	"compression" = "LZ4"
);



