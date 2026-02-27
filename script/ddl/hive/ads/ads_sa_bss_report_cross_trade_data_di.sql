drop table if exists sahm_ads.ads_sa_bss_report_cross_trade_data_di;
CREATE EXTERNAL TABLE if not exists sahm_ads.ads_sa_bss_report_cross_trade_data_di(
	init_date string comment '同步日期',
	report_uuid string comment 'uuid',
	broker_id bigint comment '券商席位号',
	market int comment '市场',
	exchange_type string comment '市场1:K 2:P 4:TV 8:SA else:market',
	stock_code string comment '证券代码',
	stock_name string comment '证券名称',
    stock_name_en string comment '证券名称英文',
    stock_name_sa string comment '证券名称沙文',
	money_type int comment '货币',
	currency string comment '货币1:CNY 2:HKD 3:USD 4:SGD 16:MYR 32:SRA else:money_type',
	trade_date string comment '交易日期',
	trade_time string comment '时间',
	order_id bigint comment '订单号',
	entrust_id bigint comment '委托号',
	trade_view_id bigint comment '合单id',
    order_id_to_party string comment '委托订单ID(委托订单ID，我方发起的订单ID)',
    order_id_from_party string comment '订单ID（OCG执行的订单ID，由party方发起的订单ID）',
    order_id_from_party2 string comment '交易所给的tardeId',
    trade_match_id_from_party string comment '港交所关联匹配编号，同清算关联',
	buy_sell int comment '买卖方向 委托类型(1:买；2:卖；3:买入平仓；4:卖空开仓)',
	quantity decimal(32,9) comment '成交数量', --修改为decimal
	price decimal(32,9) comment '成交价格',
	corr_broker_id bigint comment '对手方席位号',
	price_entrust_limit int comment '委托属性',
	match_method int comment '匹配方式',
	cross_trade int comment '交叉盘',
	account_owner_id string comment 'BSS客户号',--修改为string
	fund_account string comment '资金号',
	client_name string comment '客户姓名',
	client_name_cn string comment '客户姓名',
	platform bigint comment '下单平台',
	order_status int comment '委托状态',
	created_by string COMMENT '创建人',
	updated_by string COMMENT '更新人',
	created_time timestamp COMMENT '创建时间',
	updated_time timestamp COMMENT '更新时间'
) COMMENT '沙特金融39号交叉盘报表'
PARTITIONED BY (ds string comment '交易日期')
ROW FORMAT SERDE 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION 's3a://sa-hs-onedata-feature/batch/sahm_ads/ads_sa_bss_report_cross_trade_data_di';