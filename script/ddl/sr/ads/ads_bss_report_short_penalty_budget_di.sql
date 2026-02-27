CREATE TABLE IF NOT EXISTS sahm_ads.ads_bss_report_short_penalty_budget_di (
report_date date NULL COMMENT "报表日期",   
confirm_date int(11) NULL COMMENT "罚息归本日期",   
client_id bigint(20) NULL COMMENT "恒生号",   
market varchar(10) NULL COMMENT "市场",   
stock_code varchar(100) NULL COMMENT "证券代码",   
money_type varchar(10) NULL COMMENT "币种",   
trade_date varchar(10) NULL COMMENT "交易日期",   
report_id   varchar(25)	comment'报表id',
account_owner_id   bigint   comment'客户号',
account_asset_id     bigint comment'账户资产id',
base_money_account_id  bigint  comment  '资金号',
english_name    varchar(100)   comment  '英文名',
chinese_name    varchar(100)  comment  '中文名',
account_category   varchar(4)  comment  '账户类别',
org_type   varchar(4)  comment  '客户类别,1=个人；2=机构；3=自营',
asset_status  varchar(4)   comment  '账户状态。1=正常；2=冻结；3=挂失；4=销户；5=休眠',
auto_short_penalty  decimal(32,9)   comment'卖空自动计算罚息',
adjust_short_penalty    decimal(32,9)   comment'调整卖空罚息',
short_penalty   decimal(32,9)   comment'总卖空罚息',
fx_hk_rate  decimal(32,9)   comment'兑换港币汇率',
stock_id    int comment'证券id',
stock_name  varchar(100)    comment'证券名称',
stock_english_name  varchar(100)    comment'证券英文名称',
last_price  decimal(32,9)   comment'价格',
short_rate  decimal(32,9)   comment'沽空利率',
holding_qty decimal(32,9)  comment'证券数量',
penalty_calc_standard   decimal(32,9)   comment'罚息计费基准',
calc_standard   decimal(32,9)   comment'计费基准',
created_by  varchar(50)  comment'创建人',
updated_by  varchar(50)   comment'更新人',
created_time  datetime  comment'创建时间',
updated_time  datetime  comment'更新时间'
)ENGINE=OLAP
DUPLICATE KEY(report_date,confirm_date,client_id,market,stock_code)
COMMENT '89号报表-预算卖空罚息流水'
PARTITION BY RANGE(`report_date`)
(PARTITION p2023 VALUES [('2023-01-01'), ('2024-01-01')))
DISTRIBUTED BY HASH(`report_date`) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p"
);



