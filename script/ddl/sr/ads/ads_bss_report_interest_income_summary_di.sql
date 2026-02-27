CREATE TABLE IF NOT EXISTS sahm_ads.ads_bss_report_interest_income_summary_di (
report_date string  comment '月份',
money_type  varchar(10)  comment  '币种',
init_date date comment '报表日期YYYYMMDD',
confirm_date    int comment '卖空罚息归本的日期',
transaction_code   varchar(50)  comment '卖空罚息归本的流水号',
market    varchar(10)    comment  '市场',
client_id    bigint   comment'恒生号',
trade_date    int comment '交易日期',
value_date      int comment '卖空罚息归本的生效日期',
account_owner_id   bigint   comment'客户号',
account_asset_id     bigint comment'账户资产id',
base_money_account_id  bigint  comment  '资金号',
english_name    varchar(100)  comment  '英文名',
chinese_name    varchar(100)  comment  '中文名',
account_category   varchar(4)  comment  '账户类别',
account_status   varchar(4)  comment  '账户状态',
org_type   varchar(4)  comment  '客户类别,1=个人,2=机构,3=自营',
dr_amount   decimal(32,9)   comment  '减钱(<0)',
cr_amount   decimal(32,9)   comment  '加钱(>0)',
narrative   varchar(500)        comment  '备注',
transfer_biz_type   int  comment  '业务标识',
biz_code    varchar(10) comment  '业务标识编号',
occur_time  datetime    comment  '发生时间',    
target_market_ccy   varchar(10) comment'目标币种',
target_market_ccy_rate  decimal(32,9)   comment'目标币种汇率',                                                   
created_by  varchar(50)  comment'创建人',
updated_by  varchar(50)  comment'更新人',
created_time  datetime  comment'创建时间',
updated_time  datetime  comment'更新时间'
)ENGINE=OLAP
DUPLICATE KEY(report_date,money_type,init_date,confirm_date,transaction_code)
COMMENT '13/88-号报表-卖空罚息流水'
PARTITION BY RANGE(`init_date`)
(PARTITION p2023 VALUES [('2023-01-01'), ('2024-01-01')))
DISTRIBUTED BY HASH(`init_date`) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p"
);
