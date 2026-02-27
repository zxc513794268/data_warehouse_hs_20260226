CREATE TABLE ads_bss_report_cross_trade_data_di (
    trade_date date comment '交易日期',
    market int comment '市场',
    broker_id bigint comment '券商席位号',
    stock_code varchar(32) comment '证券代码',
    init_date date comment '同步日期',
    report_uuid varchar(32) comment 'uuid',
    exchange_type varchar(32) comment '市场1:K 2:P 4:TV 8:SA else:market',
    stock_name varchar(256) comment '证券名称',
    stock_name_en varchar(256) comment '证券名称英文',
    stock_name_sa varchar(256) comment '证券名称沙文',
    money_type int comment '货币',
    currency varchar(32) comment '货币1:CNY 2:HKD 3:USD 4:SGD 16:MYR 32:SRA else:money_type',
    trade_time varchar(32) comment '时间',
    order_id bigint comment '订单号',
    entrust_id bigint comment '委托号',
    trade_view_id bigint comment '合单id',
    order_id_to_party varchar(32) null comment '委托订单ID(委托订单ID，我方发起的订单ID)',
    order_id_from_party varchar(32) null comment '订单ID（OCG执行的订单ID，由party方发起的订单ID）',
    order_id_from_party2 varchar(32) null comment '交易所给的tardeId',
    trade_match_id_from_party varchar(32) comment '港交所关联匹配编号，同清算关联',
    buy_sell int comment '买卖方向 委托类型(1:买；2:卖；3:买入平仓；4:卖空开仓)',
    quantity decimal(32,9) comment '成交数量', --修改为decimal
    price decimal(32,9) comment '成交价格',
    corr_broker_id bigint comment '对手方席位号',
    price_entrust_limit int comment '委托属性',
    match_method int comment '匹配方式',
    cross_trade int comment '交叉盘',
    account_owner_id varchar(32) comment 'BSS客户号', --修改为decimal
    fund_account varchar(32) comment '资金号',
    client_name varchar(256) null comment '客户姓名',
    client_name_cn varchar(256) null comment '客户姓名',
    platform bigint comment '下单平台',
    order_status int comment '委托状态',
    created_by varchar(32) COMMENT '创建人',
    updated_by varchar(32) COMMENT '更新人',
    created_time datetime COMMENT '创建时间',
    updated_time datetime COMMENT '更新时间'
) ENGINE=OLAP
DUPLICATE KEY(trade_date,market,broker_id,stock_code)
COMMENT "沙特金融39号交叉盘报表"
PARTITION BY RANGE(init_date)
(
	START ("2023-01-01") END ("2023-06-15") EVERY (INTERVAL 1 day)
)
DISTRIBUTED BY HASH(market,broker_id,stock_code) BUCKETS 3
PROPERTIES (
	"replication_num" = "3",
	"dynamic_partition.enable" = "true",
	"dynamic_partition.time_unit" = "DAY",
	"dynamic_partition.time_zone" = "Asia/Shanghai",
	"dynamic_partition.start" = "-2147483648",
	"dynamic_partition.end" = "5",
	"dynamic_partition.prefix" = "p",
	"dynamic_partition.buckets" = "3",
	"in_memory" = "false",
	"storage_format" = "DEFAULT",
	"enable_persistent_index" = "false",
	"compression" = "LZ4"
);