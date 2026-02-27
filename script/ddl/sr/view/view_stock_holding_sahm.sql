CREATE VIEW view_stock_holding_sahm (
                                     id,
                                     account_owner_id COMMENT "客户账号",
                                     asset_account_id COMMENT "资产账号",
                                     stock_code COMMENT "股票代码",
                                     stock_name COMMENT "股票名称",
                                     market COMMENT "市场",
                                     current_share COMMENT "当前持有股数",
                                     holding COMMENT "已交收数量",
                                     underdue COMMENT "未交收数量",
                                     net_holding COMMENT "账面数量",
                                     today_trade_buy_share COMMENT "当日买入数量",
                                     today_trade_sell_share COMMENT "当日卖出数量",
                                     law_freeze_balance_share COMMENT "法务冻结数量",
                                     other_freeze_balance_share COMMENT "非交易冻结数量",
                                     fx_rate COMMENT "汇率",
                                     custodian COMMENT "托管商",
                                     branch_name COMMENT "托管商",
                                     account_number COMMENT "托管商账户",
                                     trade_platform COMMENT "交易平台",
                                     suspend_status COMMENT "停用状态",
                                     shortable COMMENT "可沽空",
                                     inflated_share COMMENT "虚增虚减",
                                     money_type COMMENT "币种",
                                     position_status COMMENT "头寸状态",
                                     stock_status COMMENT "股票状态",
                                     suspend_days COMMENT "停用天数",
                                     settling_share COMMENT "交收中"
    ) AS
SELECT
    a.id,
    a.account_owner_id,
    a.asset_account_id,
    a.stock_code,
    d.english_name AS stock_name,
    a.market,
    COALESCE (a.current_share, 0 ) AS current_share,
    COALESCE (a.holding_balance_share, 0 ) AS holding,
    a.need_settle_in_from_party AS underdue,
    ((a.holding_balance_share + a.need_settle_in_from_party ) + a.today_trade_buy_share ) - a.today_trade_sell_share  + a.SETTLING_SHAREAS net_holding,
    a.today_trade_buy_share,
    a.today_trade_sell_share,
    a.law_freeze_balance_share,
    a.other_freeze_balance_share,
    CASE
        WHEN ( b.calculate_method = 0 ) THEN
            b.rate
        WHEN ( b.calculate_method = 1 ) THEN
            (
                round( 1 / b.rate, 4 ))
        END AS fx_rate,
    a.custodian_id AS custodian,
    case when account_info.money_account_category = 1 and a.position_status = 1 then 'Cash'
         when account_info.money_account_category = 2 and a.position_status = 1 then 'Margin Long'
         when account_info.money_account_category = 2 and a.position_status = 2 then 'Margin Short'
         when account_info.money_account_category = 3 then 'Comprehensive'
         when a.position_status = 0 and account_info.money_account_category = 2 then
             case when a.LONG_PRE_OPEN_SHARE != 0 then 'Margin Long'
                  when a.SHORT_PRE_OPEN_SHARE != 0 then 'Margin Short'
                  when a.LONG_PRE_OPEN_SHARE = 0 and a.SHORT_PRE_OPEN_SHARE = 0 and a.holding_balance_share <0 then 'Margin Short'
                  else 'Margin Long'
                 end
         else 'Margin Long'
        end as branch_name,
    fix_account.account_number,
    a.trade_platform,
    CASE WHEN d.status = 2 AND  d.suspend_days > 3  THEN concat( 'Trade Suspended on ', d.suspend_date, ' > 3days' )
         WHEN d.status = 4 AND  d.suspend_days > 3  THEN concat( 'Trade Suspended on ', d.suspend_date, ' > 3days' )
         WHEN d.status = 5 AND  d.suspend_days > 3  THEN concat( 'Trade Suspended on ', d.suspend_date, ' > 3days' )
         WHEN d.status = 2 AND  d.suspend_days <= 3  THEN concat( 'Trade Suspended on ', d.suspend_date, ' <= 3days' )
         WHEN d.status = 4 AND  d.suspend_days <= 3  THEN concat( 'Trade Suspended on ', d.suspend_date, ' <= 3days' )
         WHEN d.status = 5 AND  d.suspend_days <= 3  THEN concat( 'Trade Suspended on ', d.suspend_date, ' <= 3days' )
        END AS suspend_status,
    CASE WHEN ( c.short_switch IS NULL ) THEN 'N'
         WHEN ( c.short_switch = - 1 ) THEN 'N' ELSE 'Y'
        END AS shortable,
    CASE WHEN ( sahm_dwd.a.inflated_share IS NULL ) THEN 0
         ELSE sahm_dwd.a.inflated_share
        END AS inflated_share,
    sahm_dwd.a.money_type,
    sahm_dwd.a.position_status,
    d.status AS stock_status,
    d.suspend_days,
    a.SETTLING_SHARE as settling_share
FROM
    sahm_dwd.view_base_stock_holding_sahm AS a
        LEFT OUTER JOIN (
        SELECT
            sahm_ods.ods_bss_isdbiz_exchange_rate.origin_money_type,
            sahm_ods.ods_bss_isdbiz_exchange_rate.rate,
            sahm_ods.ods_bss_isdbiz_exchange_rate.calculate_method
        FROM
            sahm_ods.ods_bss_isdbiz_exchange_rate
        WHERE
                sahm_ods.ods_bss_isdbiz_exchange_rate.data_status = 0
          AND sahm_ods.ods_bss_isdbiz_exchange_rate.exchange_rate_type = 2
          AND sahm_ods.ods_bss_isdbiz_exchange_rate.dest_money_type = 32
    ) b
                        ON
                                b.origin_money_type = sahm_dwd.a.money_type
        LEFT OUTER JOIN (
        SELECT
            sahm_ods.t1.id,
            sahm_ods.t1.stock_id,
            sahm_ods.t1.short_switch
        FROM
            sahm_ods.ods_bss_isdbiz_margin_ratio AS t1
        WHERE
                `sahm_ods`.`t1`.`id`= (
                SELECT
                    max(`sahm_ods`.`t2`.`id`) AS`max( t2.id )`
                FROM
                    `sahm_ods`.`ods_bss_isdbiz_margin_ratio`AS`t2`
                WHERE
                    (
                            (`sahm_ods`.`t1`.`stock_id`=`sahm_ods`.`t2`.`stock_id`)
                            AND (`sahm_ods`.`t2`.`status`= 0 )
                        )
                  AND (`sahm_ods`.`t2`.`mode_type`= 1 )

            ) AND (`sahm_ods`.`t1`.`status`= 0 )
          AND (`sahm_ods`.`t1`.`mode_type`= 1 )
    ) c
                        ON
                                c.stock_id = sahm_dwd.a.stock_id
        LEFT OUTER JOIN (
        SELECT
            ods_bss_isdbiz_security_basic_info.id,
            ods_bss_isdbiz_security_basic_info.suspend_days,
            ods_bss_isdbiz_security_basic_info.status,
            ods_bss_isdbiz_security_basic_info.suspend_date,
            ods_bss_isdbiz_security_basic_info.english_name
        FROM
            sahm_ods.ods_bss_isdbiz_security_basic_info
        WHERE
                ods_bss_isdbiz_security_basic_info.delete_flag = 0
    ) d
                        ON
                                d.id = a.stock_id
        LEFT OUTER JOIN (
        SELECT
            account_owner_id,
            asset_account_id,
            money_account_category,
            wht_rate
        FROM
            sahm_dwd.view_account_basic_info_sahm
    ) account_info
                        ON
                                    a.account_owner_id = account_info.account_owner_id
                                AND a.asset_account_id = account_info.asset_account_id
        left join(
        select
            ID
             ,NAME
             , CUSTODIAN_ID
             ,CURRENCY
        from
            sahm_ods.ods_bss_isdbiz_branch_holding_info
        where status != -99
    ) branch
                 on
                             (case when account_info.money_account_category = 1 and a.position_status = 1 then 'Cash'
                                   when account_info.money_account_category = 2 and a.position_status = 1 then 'Margin Long'
                                   when account_info.money_account_category = 2 and a.position_status = 2 then 'Margin Short'
                                   when account_info.money_account_category = 3 then 'Comprehensive'
                                   when a.position_status = 0 and account_info.money_account_category = 2 then
                                       case when a.LONG_PRE_OPEN_SHARE != 0 then 'Margin Long'
                                            when a.SHORT_PRE_OPEN_SHARE != 0 then 'Margin Short'
                                            when a.LONG_PRE_OPEN_SHARE = 0 and a.SHORT_PRE_OPEN_SHARE = 0 and a.holding_balance_share <0 then 'Margin Short'
                                            else 'Margin Long'
                                           end
                                   else 'Margin Long'
                                 end)  = branch.NAME
                         and a.custodian_id = branch.CUSTODIAN_ID
                         and a.money_type = branch.CURRENCY
        LEFT OUTER JOIN (
        SELECT
            market,
            account_number,
            side,
            option_call_side,
            option_put_side,
            custodian_id,
            branch_id,
            account_category,
            wht_rate
        FROM
            sahm_ods.ods_bss_isdbiz_fix_account AS fix_account
        WHERE
            sahm_ods.fix_account.status != - 99
  AND sahm_ods.fix_account.side > 0
  AND sahm_ods.fix_account.option_call_side = 0
  AND sahm_ods.fix_account.option_put_side = 0
    ) fix_account
                        ON
                                    account_info.money_account_category = fix_account.account_category
                                AND sahm_dwd.a.custodian_id = fix_account.custodian_id
                                AND account_info.wht_rate = fix_account.wht_rate
                                AND sahm_dwd.a.market = fix_account.market
                                and branch.ID = fix_account.branch_id
WHERE
    a.stock_type != 8192
  and (a.holding_balance_share!= 0 or current_share != 0);