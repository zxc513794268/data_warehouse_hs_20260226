--@author:   junpeng.quan
--@time:     2024/9/20 14:11
--@version:  1.0.0
--@desc:     
--@modify:   

USE sahm_ads;

DROP VIEW IF EXISTS ads_view_sa_trd_client_asset_jour_inf_di;

CREATE VIEW IF NOT EXISTS ads_view_sa_trd_client_asset_jour_inf_di
(
       member_id COMMENT '用户ID'
     , hs_no COMMENT '华盛号'
     , client_id COMMENT '客户号'
     , account_owner_id COMMENT 'Bss id'
     , fund_account COMMENT '资金账号'
     , trade_date COMMENT '交易日期'
     , money_type COMMENT '币种'
     , target_money_type COMMENT '目标币种(资金划转记录)'
     , business_type COMMENT '业务类型：1、2、3...12等'
     , business_remark COMMENT '业务描述:入金、出金等'
     , occur_time COMMENT '发生时间'
     , balance COMMENT '金额'
     , actual_balance COMMENT '实际发生金额'
     , actual_balance_sar COMMENT '实际发生金额'
     , actual_balance_usd COMMENT '实际发生金额(美元)'
     , other_fee COMMENT '费用'
     , quantity COMMENT '转股业务数量'
     , stock_code COMMENT '股票代码'
     , stock_name COMMENT '股票名称'
     , trade_price COMMENT '转股成本价格'
     , last_price COMMENT '收盘价'
     , remark COMMENT '备注'
     , created_time COMMENT '创建时间'
     , updated_time COMMENT '更新时间'
     , occur_date COMMENT ''
     , ds COMMENT '分区日期'
)
AS
WITH settle_exchange_rate AS
         (
             SELECT balance_log_date
                  , origin_currency
                  , dest_currency
                  , MAX(rate) AS rate
             FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
             WHERE exchange_rate_type = 2
               AND calculate_method = 0
               AND data_status = 1
             GROUP BY balance_log_date
                    , origin_currency
                    , dest_currency
         )
SELECT a.member_id
     , a.hs_no
     , a.client_id
     , a.account_owner_id
     , a.fund_account
     , a.trade_date
     , a.money_type
     , a.target_money_type
     , a.business_type
     , a.business_remark
     , a.occur_time
     , a.balance
     , a.actual_balance
     , a.actual_balance * `if`(a.money_type = 'SAR', 1, sar_er.rate) AS actual_balance_sar
     , a.actual_balance * `if`(a.money_type = 'USD', 1, usd_er.rate) AS actual_balance_usd
     , a.other_fee
     , a.quantity
     , a.stock_code
     , a.stock_name
     , a.trade_price
     , a.last_price
     , a.remark
     , a.created_time
     , a.updated_time
     , a.occur_date
     , a.ds
FROM (
         SELECT member_id
              , hs_no
              , client_id
              , account_owner_id
              , fund_account
              , trade_date
              , money_type
              , target_money_type
              , business_type
              , business_remark
              , occur_time
              , balance
              , actual_balance
              , other_fee
              , quantity
              , stock_code
              , stock_name
              , trade_price
              , last_price
              , remark
              , created_time
              , updated_time
              , ds
              , SUBSTR(occur_time, 1, 10) AS occur_date
         FROM sahm_dws.dws_sas_trd_client_asset_jour_inf_di
     ) a
LEFT JOIN settle_exchange_rate sar_er
ON a.occur_date = sar_er.balance_log_date AND a.money_type = sar_er.origin_currency AND sar_er.dest_currency = 'SAR'
LEFT JOIN settle_exchange_rate usd_er
ON a.occur_date = usd_er.balance_log_date AND a.money_type = usd_er.origin_currency AND usd_er.dest_currency = 'USD';