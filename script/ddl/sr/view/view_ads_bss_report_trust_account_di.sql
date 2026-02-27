CREATE view if not exists sahm_ads.view_ads_bss_report_trust_account_di
(
 business_date               comment '营业日'
,account_owner_id            comment '柜台客户id'
,fund_account                comment '资金账号'
,english_name                comment '英文名'
,ae_code                     comment '经纪人(默认1000)'
,money_type                  comment '币种'
,account_type                comment '账户类型:C/M'
,product                     comment '产品类型:NA(cash/margin)'
,org_flag                    comment '客户类型:0,1,2,3,4等'
,client_type                 comment '客户类型:1-PERSONAL,2-ORGANIZATION等'
,amount_segregated_pre       comment 'T-1日隔离银行中的金额'
,available_balance_pre       comment 'T日已交收金额'
,today_settlement            comment 'T+1要交收的金额'
,net_balance_before_2001     comment '除去2001的净金额'
,internal_transfer_in        comment '当前交易日内部转入的资金流水金额汇总(预留)'
,internal_transfer_out       comment '当前交易日内部转出的资金流水金额汇总(预留)'
,short_sell_im_t1            comment '上一日客户沽空保证金冻结金额(预留)'
,received_cash_collateral    comment '可以取出的沽空現金保證金(预留)'
,change                      comment '变动金额'
,amount_segregated           comment 'T日隔离银行中的金额'
,repayment_of_margin         comment '保证金贷款还款/保证金贷款借入'
,option_exercise_assignment  COMMENT  '延期期权行权'
,pre_sell                    comment '前一天结转的净卖出交易'
,pre_buy_remaining           comment '前一天净买入交易的剩余余额'
,t_sell                      comment '净卖出交易今天要结算并且总是零(预留)'
,t_buy_initial               comment '今日将结算净买入交易'
,pre_2001                    comment 'T日2001报表的总金额'
,created_by                  comment '创建人'
,updated_by                  comment '更新人'
,created_time                comment '创建时间'
,updated_time                comment '更新时间'
)
comment '15号报表+20001报表金额'
AS
SELECT  t.`business_date`
       ,t.`account_owner_id`
       ,t.`fund_account`
       ,t.`english_name`
       ,t.`ae_code`
       ,t.`money_type`
       ,t.`account_type`
       ,t.`product`
       ,t.`org_flag`
       ,t.`client_type`
       ,t.`amount_segregated_pre`
       ,t.`available_balance_pre`
       ,t.`today_settlement`
       ,t.`net_balance_before_2001`
       ,t.`internal_transfer_in`
       ,t.`internal_transfer_out`
       ,t.`short_sell_im_t1`
       ,t.`received_cash_collateral`
       ,t.`change`
       ,t.`amount_segregated`
       ,t.`repayment_of_margin`
       ,t.`option_exercise_assignment`
       ,t.`pre_sell`
       ,t.`pre_buy_remaining`
       ,t.`t_sell`
       ,t.`t_buy_initial`
       ,-cast(coalesce(t1.pre_2001,0) as decimal(32,9)) AS pre_2001
       ,t.`created_by`
       ,t.`updated_by`
       ,t.`created_time`
       ,t.`updated_time`
FROM `sahm_ads`.`ads_bss_report_trust_account_di` t
LEFT JOIN
(
    SELECT
        a.business_date     as business_date
        ,a.account_owner_id as account_owner_id
        ,a.fund_account     as fund_account
        ,sum(case when a.last_business_date<b.report_date and b.report_date<=a.business_date then pre_2001 else 0 end) as pre_2001

    FROM
    (
        SELECT
            business_date
            ,last_business_date
            ,account_owner_id
            ,fund_account
        FROM `sahm_ads`.`ads_bss_report_trust_account_di`
    ) a
    left join
    (
        SELECT  report_date
               ,account_owner_id
               ,fund_account
               ,SUM(case WHEN biz_type = 2 THEN -withdrawal WHEN biz_type = 1 THEN deposit end) AS pre_2001
        FROM sahm_dwd.view_account_capital_journal_info_sahm
        WHERE currency = 'USD'
        GROUP BY  report_date
                 ,account_owner_id
                 ,fund_account
    ) b on a.account_owner_id=b.account_owner_id
    and a.fund_account = b.fund_account
    and a.business_date>=b.report_date
    and b.report_date>a.last_business_date
    group by a.business_date,a.account_owner_id,a.fund_account
) t1
ON t.business_date=t1.business_date and t.account_owner_id = t1.account_owner_id AND t.fund_account = t1.fund_account