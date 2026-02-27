CREATE view if not exists sahm_ads.view_ads_bss_report_option_transaction_di
(
balance_log_date           COMMENT '营业日期'
, account_owner_id         COMMENT '客户号'
, org_flag                 COMMENT '客户类型'
, money_account_status     COMMENT '账户状态'
, ae_code                  COMMENT '经纪人号'
, stock_code               COMMENT '股票代码'
, money_type               COMMENT '币种:USD/HKD/SAR等'
, settlement_type          COMMENT '结算方式'
, exchange_type            COMMENT '市场:P-美股'
, trade_date               COMMENT '交易日'
, settlement_date          COMMENT '交收日'
, asset_account_id         COMMENT '证券号'
, account_owner_status     COMMENT '客户状态'
, client_code              COMMENT '客户号-资金号'
, client_name              COMMENT 'bss客户英文名'
, ref_no                   COMMENT '交易合同号(即底表id)'
, platform                 COMMENT '平台'
, comm_code                COMMENT '期权正股代码(期权代码空格前缀)'
, option_type              COMMENT '期权类型:C-Call/P-Put(其余为null-NOT_SETUP)'
, product_type             COMMENT '期权产品类型'
, entrust_bs               COMMENT '交易方向:1/2/3/4等'
, long_short               COMMENT '交易类型:Long/Short'
, total_quantity           COMMENT '交易数量'
, trade_price              COMMENT '交易价格'
, multiplier               COMMENT '合约乘数'
, strike_price             COMMENT '执行价格'
, expiry_date              COMMENT '到期日期'
, gloss_amount             COMMENT '成交金额'
, net_amount               COMMENT '交收金额'
, total_cost               COMMENT '总费用'
, ibond_interest           COMMENT '买卖债券费用'
, fare0                    COMMENT '交易佣金(P:Commision)'
, fare1                    COMMENT 'P:US SEC Fee'
, fare2                    COMMENT 'P:Transaction Fee'
, fare3                    COMMENT ''
, fare4                    COMMENT 'P:Regulatory Fee(期权)'
, fare5                    COMMENT 'P: clearing fee(期权)'
, fare6                    COMMENT '平台费(P:Platform Fee)'
, fare7                    COMMENT 'P:Exchange Fee'
, fare8                    COMMENT ''
, fare9                    COMMENT ''
, farex                    COMMENT 'P:Delivery Fee(美交收费)'
, farey                    COMMENT ''
, created_by               COMMENT '创建人'
, updated_by               COMMENT '更新人'
, created_time             COMMENT '创建时间'
, updated_time             COMMENT '更新时间'
, is_va_etf                COMMENT '期权标的是否虚拟货币'
) comment '95号期权行权报表视图'
AS
select
  t.balance_log_date
, t.account_owner_id
, t.org_flag
, t.money_account_status
, t.ae_code
, t.stock_code
, t.money_type
, t.settlement_type
, t.exchange_type
, t.trade_date
, t.settlement_date
, t.asset_account_id
, t.account_owner_status
, t.client_code
, t.client_name
, t.ref_no
, t.platform
, t.comm_code
, t.option_type
, t.product_type
, t.entrust_bs
, t.long_short
, t.total_quantity
, t.trade_price
, t.multiplier
, t.strike_price
, t.expiry_date
, t.gloss_amount
, t.net_amount
, t.total_cost
, t.ibond_interest
, t.fare0
, t.fare1
, t.fare2
, t.fare3
, t.fare4
, t.fare5
, t.fare6
, t.fare7
, t.fare8
, t.fare9
, t.farex
, t.farey
, t.created_by
, t.updated_by
, t.created_time
, t.updated_time
, case when t1.stock_code is not null then 1 else 0 end as is_va_etf
FROM sahm_ads.ads_bss_report_option_transaction_di t
left join
(
    select
    distinct code as stock_code
    from sahm_ods.ods_bss_isdbiz_security_basic_info_specific
    where DELETED=0 and SPECIFIC=1
) t1
on t.comm_code=t1.stock_code