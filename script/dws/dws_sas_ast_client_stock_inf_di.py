#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : dws_sas_ast_client_stock_inf_di.py
# Program Version       : V1.00
# Function Description  : dws层开发脚本
# Business Description  : 客户持仓表
# Parameter Description :
# Execution Frequency   ：day
# Author                : junpeng.quan
# Create Date           : 2023/3/9
# Data Source           : "dim_sa_pub_trade_date_df", "dwd_sas_ast_us_security_holding_pat_di",dwd_sas_ast_us_security_holding_pat_new_di, "dwd_sas_ast_security_holding_pat_di", "dim_sa_pub_stock_basic_inf_df", "dws_sas_var_stock_price_inf_di", "dwd_sas_agt_settle_margin_ratio_di", "dwd_sas_acc_customer_fund_account_df"
# Log                   :
# **************************************************************************************************
import datetime

from pyspark.sql import SparkSession
import sys


def get_biz_date(spark, db_name, tbl_name, date, rebuild_biz_days=1):
    """
    获取所需营业日期
    :param spark:
    :param db_name: 库名
    :param tbl_name: 表名
    :param date: 对应日期
    :param rebuild_biz_days: 需要回溯重建的营业日天数
    :return: biz_date: 最近的一个营业日
             pre_biz_date: 根据回溯天数向前找的第n个营业日
    """

    trade_date_df = spark.sql(f"""
    SELECT  MAX(if(rn = 1,trade_date,null))                  AS biz_date
           ,MIN(if(rn = {rebuild_biz_days},trade_date,null)) AS pre_biz_date
           ,MAX(if(us_trade_status = 1,trade_date,null))     AS us_trade_date
    FROM
    (
        SELECT  trade_date
               ,us_trade_status
               ,row_number() over(order by trade_date desc) AS rn
        FROM {db_name}.{tbl_name}
        WHERE trade_date <= '{date}'
        AND (sa_trade_status = 1 or us_trade_status = 1) 
    );
    """)

    biz_date = trade_date_df.first().biz_date
    pre_biz_date = trade_date_df.first().pre_biz_date
    us_trade_date = trade_date_df.first().us_trade_date
    return biz_date, pre_biz_date, us_trade_date


def is_table_empty(spark, database_name, table_name, date):
    """
    判断表
    :param database_name: 数据库名
    :param table_name: 对应表名
    :param date: 对应日期
    :return:
    """

    ptn_cnt_df = spark.sql(f"""
        SELECT  COUNT(1) as cnt
        FROM {database_name}.{table_name}
        WHERE ds = '{date}';
    """)

    if int(ptn_cnt_df.first().cnt) == 0:
        return True
    else:
        return False


def date_range(str_from, str_to, format='%Y-%m-%d'):
    """日期generator"""
    dfrom = datetime.datetime.strptime(str_from, format)
    dto = datetime.datetime.strptime(str_to, format)
    while dfrom <= dto:
        yield dfrom
        dfrom += datetime.timedelta(1)


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_ast_client_stock_inf_di").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter ===================================================================================================####

    # User-defined  variable
    execution_date = sys.argv[1]
    dwd = "sahm_dwd"
    dws = "sahm_dws"
    dim = "sahm_dim"
    target_table = "dws_sas_ast_client_stock_inf_di"
    dim_sa_pub_trade_date_df = "dim_sa_pub_trade_date_df"
    dwd_sas_ast_us_security_holding_pat_di = "dwd_sas_ast_us_security_holding_pat_di"
    dwd_sas_ast_us_security_holding_pat_new_di = "dwd_sas_ast_us_security_holding_pat_new_di"

    dwd_sas_ast_security_holding_pat_di = "dwd_sas_ast_security_holding_pat_di"
    dim_sa_pub_stock_basic_inf_df = "dim_sa_pub_stock_basic_inf_df"
    dws_sas_var_stock_price_inf_di = "dws_sas_var_stock_price_inf_di"
    dwd_sas_agt_settle_margin_ratio_di = "dwd_sas_agt_settle_margin_ratio_di"
    dwd_sas_acc_customer_fund_account_df = "dwd_sas_acc_customer_fund_account_df"
    dwd_sas_agt_risk_security_calc_backup_di = "dwd_sas_agt_risk_security_calc_backup_di"
    dwd_sas_trd_trade_view_for_app_di = "dwd_sas_trd_trade_view_for_app_di"

    # Query variable
    biz_date, pre_biz_date, us_trd_date = get_biz_date(spark, dim, dim_sa_pub_trade_date_df, execution_date)
    for date in date_range(pre_biz_date, execution_date):
        execution_date = date.strftime('%Y-%m-%d')
        dates = get_biz_date(spark, dim, dim_sa_pub_trade_date_df, execution_date)
        business_date = dates[0]
        us_trade_date = dates[2]

        # 由于沙特uat数据不干净,暂时去掉上游表空数据校验
        if is_table_empty(spark, dwd, dwd_sas_ast_us_security_holding_pat_di, business_date):
            raise Exception(f"美股持仓营业日{business_date}数据为空!")
        if is_table_empty(spark, dwd, dwd_sas_ast_security_holding_pat_di, business_date):
            raise Exception(f"沙股持仓营业日{business_date}数据为空!")

        ####=========================================================================SQL====================================================================================================####

        # 整合各个市场持仓数据
        all_holding = f"""
        SELECT  uhp.client_id
               ,uhp.fund_account
               ,uhp.trade_date
               ,uhp.exchange_type
               ,uhp.money_type
               ,uhp.stock_id
               ,uhp.stock_code
               ,uhp.stock_name
               ,uhp.stock_name_en
               ,uhp.stock_type
               ,uhp.position_status -- 做多做空状态: 1-做多, 2-做空 
               ,uhp.current_share
               ,uhp.cost_price -- 成本价:如果持股股票成本价为0, 成本价 = 累计买入金额/累计买入数量, 否则成本价 = 持股股票成本价(港股同逻辑) 
               ,uhp.hq_stock_code -- 期权代码转为行情股票代码 
               ,uhp.deri_stock_code -- 美股期权对应正股/港股涡轮牛熊对应正股 
               ,uhp.holding_balance_share
               ,uhp.need_settle_in_from_party
               ,uhp.other_freeze_balance_share
               ,uhp.law_freeze_balance_share
               ,uhp.inflated_share
               ,uhp.trade_platform
               ,uhp.last_trade_date
               ,uhp.balance_log_date
               ,uhp.from_source_id
               ,uhp.account_owner_id
               ,uhp.asset_account_id
               ,uhp.trade_freeze_balance_share
               ,uhp.today_trade_buy_share
               ,uhp.today_trade_sell_share
               ,uhp.balance_share_cost_price
               ,uhp.status
               ,uhp.verify_md5
               ,uhp.flag_bit
               ,uhp.features
               ,uhp.create_time_utc
               ,uhp.update_time_utc
               ,uhp.total_sell_amount
               ,uhp.total_buy_amount
               ,uhp.total_sell_qty
               ,uhp.total_buy_qty
               ,uhp.version
               ,uhp.break_even_price
               ,uhp.total_sell_fee
               ,uhp.total_buy_fee
               ,uhp.break_even_price_from_settle
               ,uhp.view_status_bit
               ,uhp.short_total_buy_amount
               ,uhp.short_total_sell_amount
               ,uhp.short_total_sell_qty
               ,uhp.short_total_buy_qty
               ,uhp.short_total_sell_fee
               ,uhp.short_total_buy_fee
               ,uhp.settle_t1_share
               ,uhp.settle_t2_share
               ,uhp.trade_netting_share
               ,uhp.plate
               ,uhp.market_cap
               ,uhp.margin_ratio
               ,uhp.credit_ratio
               ,uhp.fx_hk_rate
               ,uhp.mortgage_value
               ,uhp.init_margin_amount
               ,uhp.current_share_after_clearing
               ,uhp.custodian_id
               ,uhp.keep_margin_amount
               ,uhp.first_holding_date
               ,uhp.last_holding_date
               ,uhp.total_sell_amount_after_settle
               ,uhp.total_buy_amount_after_settle
               ,uhp.short_total_sell_amount_settle
               ,uhp.short_total_buy_amount_settle
               ,uhpn.init_margin_item
               ,uhpn.security_mortgage_item
               ,uhpn.maintain_margin_item
        FROM
        (
            SELECT  client_id
                   ,fund_account
                   ,trade_date
                   ,'P'                                                                                                             AS exchange_type
                   ,currency                                                                                                        AS money_type
                   ,stock_id
                   ,stock_code
                   ,stock_name
                   ,security_english_name                                                                                           AS stock_name_en
                   ,stock_type
                   ,position_status -- 做多做空状态: 1-做多, 2-做空 
                   ,current_share
                   ,CASE WHEN balance_share_cost_price = 0 THEN (total_buy_amount/total_buy_qty)  ELSE balance_share_cost_price END AS cost_price -- 成本价:如果持股股票成本价为0, 成本价 = 累计买入金额/累计买入数量, 否则成本价 = 持股股票成本价(港股同逻辑) 
                   ,CASE WHEN stock_type = '8192' THEN concat(SUBSTRING_INDEX(stock_code,' ',1) ,substr(SUBSTRING_INDEX(stock_code,' ',-1),1,7) ,cast(round((substr(SUBSTRING_INDEX(stock_code,' ',-1),8)/1000)*10000,0) AS int)) END AS hq_stock_code -- 期权代码转为行情股票代码 
                   ,split(stock_code,'\\\s+')[0]                                                                                    AS deri_stock_code -- 美股期权对应正股/港股涡轮牛熊对应正股 
                   ,holding_balance_share
                   ,need_settle_in_from_party
                   ,other_freeze_balance_share
                   ,law_freeze_balance_share
                   ,inflated_share
                   ,trade_platform
                   ,last_trade_date
                   ,balance_log_date
                   ,from_source_id
                   ,account_owner_id
                   ,asset_account_id
                   ,trade_freeze_balance_share
                   ,today_trade_buy_share
                   ,today_trade_sell_share
                   ,balance_share_cost_price
                   ,status
                   ,verify_md5
                   ,flag_bit
                   ,features
                   ,create_time_utc
                   ,update_time_utc
                   ,total_sell_amount
                   ,total_buy_amount
                   ,total_sell_qty
                   ,total_buy_qty
                   ,version
                   ,break_even_price
                   ,total_sell_fee
                   ,total_buy_fee
                   ,break_even_price_from_settle
                   ,view_status_bit
                   ,short_total_buy_amount
                   ,short_total_sell_amount
                   ,short_total_sell_qty
                   ,short_total_buy_qty
                   ,short_total_sell_fee
                   ,short_total_buy_fee
                   ,settle_t1_share
                   ,settle_t2_share
                   ,trade_netting_share
                   ,plate
                   ,market_cap
                   ,margin_ratio
                   ,credit_ratio
                   ,fx_hk_rate
                   ,mortgage_value
                   ,init_margin_amount
                   ,current_share_after_clearing
                   ,custodian_id
                   ,keep_margin_amount
                   ,first_holding_date
                   ,last_holding_date
                   ,total_sell_amount_after_settle
                   ,total_buy_amount_after_settle
                   ,short_total_sell_amount_settle
                   ,short_total_buy_amount_settle
            FROM {dwd}.{dwd_sas_ast_us_security_holding_pat_di}
            WHERE ds = '{business_date}'
            AND (coalesce(current_share, 0) <> 0 or coalesce(holding_balance_share, 0) <> 0) 
        ) uhp
        LEFT JOIN
        ( -- 补充期权保证金数据
            SELECT  fund_account
                   ,currency
                   ,stock_code
                   ,init_margin_item
                   ,security_mortgage_item
                   ,maintain_margin_item
            FROM
            (
                SELECT  fund_account
                       ,currency
                       ,stock_code
                       ,init_margin_item
                       ,security_mortgage_item
                       ,maintain_margin_item
                       ,row_number() over(partition by fund_account,currency,stock_code ORDER BY trigger_type desc,update_time_utc desc) AS rn
                FROM {dwd}.{dwd_sas_ast_us_security_holding_pat_new_di}
                WHERE ds = '{us_trade_date}'
                AND (coalesce(current_share, 0) <> 0 or coalesce(holding_balance_share, 0) <> 0) 
            )
            WHERE rn = 1 
        ) uhpn
        ON uhp.fund_account = uhpn.fund_account AND uhp.money_type = uhpn.currency AND uhp.stock_code = uhpn.stock_code
        UNION ALL
        SELECT  client_id
               ,fund_account
               ,trade_date
               ,exchange_type
               ,currency                                AS money_type
               ,stock_id
               ,stock_code
               ,stock_name
               ,security_english_name                   AS stock_name_en
               ,stock_type
               ,position_status
               ,current_share
               ,CASE WHEN cast(balance_share_cost_price AS decimal(10,0)) = 0 THEN total_buy_amount/total_buy_quantity  ELSE balance_share_cost_price END cost_price
               ,concat(stock_code)                      AS hq_stock_code
               ,stock_code                              AS deri_stock_code
               ,holding_balance_share
               ,need_settle_in_from_party
               ,other_freeze_balance_share
               ,law_freeze_balance_share
               ,inflated_share
               ,trade_platform
               ,last_trade_date
               ,balance_log_date
               ,from_source_id
               ,account_owner_id
               ,asset_account_id
               ,trade_freeze_balance_share
               ,today_trade_buy_share
               ,today_trade_sell_share
               ,balance_share_cost_price
               ,status
               ,verify_md5
               ,flag_bit
               ,features
               ,create_time_utc
               ,update_time_utc
               ,total_sell_amount
               ,total_buy_amount
               ,total_sell_quantity
               ,total_buy_quantity
               ,version
               ,break_even_price
               ,total_sell_fee
               ,total_buy_fee
               ,break_even_price_from_settle
               ,view_status_bit
               ,short_total_buy_amount
               ,short_total_sell_amount
               ,short_total_sell_quantity
               ,short_total_buy_quantity
               ,short_total_sell_fee
               ,short_total_buy_fee
               ,settle_t1_share
               ,settle_t2_share
               ,trade_netting_share
               ,plate
               ,null as market_cap
               ,margin_ratio
               ,credit_ratio
               ,fx_hk_rate
               ,mortgage_value
               ,init_margin_amount
               ,current_share_after_clearing
               ,custodian_id
               ,keep_margin_amount
               ,first_holding_date
               ,last_holding_date
               ,total_sell_amount_after_settle
               ,total_buy_amount_after_settle
               ,short_total_sell_amount_settle
               ,short_total_buy_amount_settle
               ,null as init_margin_item
               ,null as security_mortgage_item
               ,null as maintain_margin_item
        FROM {dwd}.{dwd_sas_ast_security_holding_pat_di}
        WHERE ds = '{business_date}'
        AND (coalesce(current_share, 0) <> 0 or coalesce(holding_balance_share, 0) <> 0);
        """

        # 关联其它表进行处理
        basic_join_sql = f"""
        SELECT  h.client_id
               ,h.fund_account
               ,h.trade_date
               ,h.exchange_type
               ,h.money_type
               ,h.stock_code
               ,h.stock_name
               ,h.stock_name_en
               ,h.stock_type
               ,h.current_share
               ,h.position_status
               ,h.cost_price
               ,h.hq_stock_code
               ,if(h.exchange_type <> 'P',b.linked_stock,h.deri_stock_code)                            AS deri_stock_code
               ,CASE WHEN m.margin_switch = -1 THEN 1
                     WHEN h.position_status = 1 THEN coalesce(m.init_margin_ratio,1)
                     WHEN h.position_status = 2 THEN coalesce(m.init_short_margin_ratio,1)  ELSE 1 END AS init_margin_ratio -- 初始保证金比率(分做多做空) 
               ,coalesce(m.short_interest_ratio,1)                                                     AS short_interest_ratio -- 融卷利率
               ,CASE WHEN m.margin_switch = -1 THEN 1
                     WHEN h.position_status = 1 THEN coalesce(m.keep_margin_ratio,1)
                     WHEN h.position_status = 2 THEN coalesce(m.keep_short_margin_ratio,1)  ELSE 1 END AS keep_margin_ratio -- 维持保证金比率(分做多做空)
               ,if(b.suspend_days > 3 and h.exchange_type = 'P', 0, coalesce(h.current_share * p.last_price * coalesce(b.contract_size,1),0)) AS market_value -- 市值
               ,h.hq_stock_code
               ,u.member_id
               ,p.last_price
               ,b.suspens_date
               ,b.stock_name_tc
               ,b.delivery_quantity
               ,h.holding_balance_share
               ,h.need_settle_in_from_party
               ,h.other_freeze_balance_share
               ,h.law_freeze_balance_share
               ,h.inflated_share
               ,h.trade_platform
               ,h.last_trade_date
               ,b.stock_status
               ,h.balance_log_date
               ,h.from_source_id
               ,h.account_owner_id
               ,h.asset_account_id
               ,h.trade_freeze_balance_share
               ,h.today_trade_buy_share
               ,h.today_trade_sell_share
               ,h.balance_share_cost_price
               ,h.status
               ,h.verify_md5
               ,h.flag_bit
               ,h.features
               ,h.create_time_utc
               ,h.update_time_utc
               ,h.total_sell_amount
               ,h.total_buy_amount
               ,h.total_sell_qty
               ,h.total_buy_qty
               ,h.version
               ,h.break_even_price
               ,h.total_sell_fee
               ,h.total_buy_fee
               ,h.break_even_price_from_settle
               ,h.view_status_bit
               ,h.short_total_buy_amount
               ,h.short_total_sell_amount
               ,h.short_total_sell_qty
               ,h.short_total_buy_qty
               ,h.short_total_sell_fee
               ,h.short_total_buy_fee
               ,h.settle_t1_share
               ,h.settle_t2_share
               ,h.trade_netting_share
               ,h.plate
               ,h.market_cap
               ,h.margin_ratio
               ,h.credit_ratio
               ,h.fx_hk_rate
               ,h.mortgage_value
               ,h.init_margin_amount
               ,h.current_share_after_clearing
               ,h.custodian_id
               ,h.keep_margin_amount
               ,h.first_holding_date
               ,h.last_holding_date
               ,h.total_sell_amount_after_settle
               ,h.total_buy_amount_after_settle
               ,h.short_total_sell_amount_settle
               ,h.short_total_buy_amount_settle
               ,b.stock_type as stock_type_en
               ,h.init_margin_item
               ,h.security_mortgage_item
               ,h.maintain_margin_item
               ,m.margin_switch
               ,b.product_type
               ,b.is_va_etf
               ,scb.corp_action_value
               ,scb.corp_action_init_margin
               ,scb.corp_action_mainten_margin
        FROM all_holding h
        LEFT JOIN
        (
            SELECT  exchange_type
                   ,stock_code
                   ,linked_stock
                   ,cast(delivery_quantity as decimal(32,9))  AS delivery_quantity
                   ,cast(contract_size as decimal(32,9))  AS contract_size
                   ,suspend_date                    AS suspens_date -- 退市日期/过期日期
                   ,stock_name_tc
                   ,status                          AS stock_status -- 股票状态
                   ,stock_type
                   ,product_type
                   ,is_va_etf
                   ,suspend_days
            FROM {dim}.{dim_sa_pub_stock_basic_inf_df} -- 股票基础信息
            WHERE ds = '{execution_date}'
        ) b
        ON h.exchange_type = b.exchange_type AND h.stock_code = b.stock_code
        LEFT JOIN
        (
            SELECT  market_type
                   ,stock_code
                   ,last_price
            FROM {dws}.{dws_sas_var_stock_price_inf_di} -- 股票价格信息
            WHERE ds = '{execution_date}' 
        ) p
        ON h.exchange_type = p.market_type AND h.stock_code = p.stock_code
        LEFT JOIN
        (
            SELECT  exchange_type
                   ,stock_code
                   ,init_margin_ratio -- 初始保证金比率
                   ,init_short_margin_ratio -- 沽空初始保证金比率
                   ,short_interest_rate AS short_interest_ratio -- 融卷利率
                   ,keep_margin_ratio -- 维持保证金比率
                   ,keep_short_margin_ratio -- 沽空维持保证金比率
                   ,margin_switch
            FROM {dwd}.{dwd_sas_agt_settle_margin_ratio_di} -- 保证金利率表
            WHERE ds = '{business_date}' 
            AND data_status = 1
            AND '{business_date}' between date_format(effective_date, 'yyyy-MM-dd') and date_format(expiration_date, 'yyyy-MM-dd')
            AND mode_type = 1
        ) m
        ON h.exchange_type = m.exchange_type AND h.stock_code = m.stock_code
        LEFT JOIN
        (
            SELECT  member_id
                   ,fund_account
            FROM {dwd}.{dwd_sas_acc_customer_fund_account_df}
            WHERE fund_account is not null
            GROUP BY  member_id
                     ,fund_account
        ) u
        ON h.fund_account = u.fund_account
        LEFT JOIN  
        ( -- 公司行动相关风控证券指标
            SELECT fund_account
                 , exchange_type
                 , stock_code
                 , corp_action_value
                 , corp_action_init_margin
                 , corp_action_mainten_margin
            FROM {dwd}.{dwd_sas_agt_risk_security_calc_backup_di}
            WHERE ds = '{biz_date}'
        ) scb 
        ON h.fund_account = scb.fund_account AND h.exchange_type = scb.exchange_type AND h.stock_code = scb.stock_code
        """

        # 最终结果sql
        insert_sql = f"""
        INSERT OVERWRITE TABLE {dws}.{target_table} PARTITION(ds)
        SELECT  '{execution_date}'                                                                    AS init_date
               ,a.exchange_type as exchange_type
               ,money_type
               ,a.fund_account as stock_account
               ,member_id
               ,client_id
               ,a.stock_code as stock_code
               ,deri_stock_code
               ,stock_name_tc
               ,stock_name_en
               ,stock_name
               ,coalesce(current_share,0)                                                             AS current_quantity
               ,coalesce(delivery_quantity,1)                                                         AS delivery_quantity
               ,0                                                                                     AS correct_quantity
               ,coalesce(last_price,0)                                                                AS last_price
               ,coalesce(cost_price,0)                                                                AS cost_price
               ,stock_type
               ,position_status
               ,init_margin_ratio
               ,short_interest_ratio
               ,keep_margin_ratio
               ,CASE WHEN stock_type = '8192' THEN abs(coalesce(init_margin_item, 0))
                     WHEN stock_type <> '8192' THEN abs(coalesce(market_value * init_margin_ratio, 0)) 
                     ELSE 0 END AS margin_init_amount
               ,CASE WHEN stock_type = '8192' THEN abs(coalesce(maintain_margin_item, 0))
                     WHEN stock_type <> '8192' THEN abs(coalesce(market_value * keep_margin_ratio, 0))
                     ELSE 0 END AS margin_keep_amount
               ,market_value
               ,CASE WHEN stock_type <> '8192'  AND position_status = 1 THEN market_value * (1 - init_margin_ratio)
                     WHEN stock_type <> '8192'  AND position_status = 2 THEN market_value * (1 + init_margin_ratio) 
                     WHEN stock_type = '8192'  AND position_status = 1  THEN 0
                     WHEN stock_type = '8192'  AND position_status = 2  THEN coalesce(security_mortgage_item, 0)
                ELSE 0 END AS margin_value -- 可抵押价值：position_status = 1 做多:市值*（1-初始保证金比率） position_status = 2 做空:市值*（1+初始保证金比率）
               ,hq_stock_code
               ,suspens_date
               ,holding_balance_share
               ,need_settle_in_from_party
               ,other_freeze_balance_share
               ,law_freeze_balance_share
               ,inflated_share
               ,trade_platform
               ,cast(b.last_trade_date as int) as last_trade_date
               ,stock_status
               ,current_timestamp
               ,current_timestamp
               ,from_source_id
               ,account_owner_id
               ,asset_account_id
               ,trade_freeze_balance_share
               ,today_trade_buy_share
               ,today_trade_sell_share
               ,balance_share_cost_price
               ,status
               ,verify_md5
               ,flag_bit
               ,features
               ,create_time_utc
               ,update_time_utc
               ,total_sell_amount
               ,total_buy_amount
               ,total_sell_qty
               ,total_buy_qty
               ,version
               ,break_even_price
               ,total_sell_fee
               ,total_buy_fee
               ,break_even_price_from_settle
               ,view_status_bit
               ,short_total_buy_amount
               ,short_total_sell_amount
               ,short_total_sell_qty
               ,short_total_buy_qty
               ,short_total_sell_fee
               ,short_total_buy_fee
               ,settle_t1_share
               ,settle_t2_share
               ,trade_netting_share
               ,plate
               ,market_cap
               ,margin_ratio
               ,credit_ratio
               ,fx_hk_rate
               ,mortgage_value
               ,init_margin_amount
               ,current_share_after_clearing
               ,custodian_id
               ,keep_margin_amount
               ,first_holding_date
               ,last_holding_date
               ,total_sell_amount_after_settle
               ,total_buy_amount_after_settle
               ,short_total_sell_amount_settle
               ,short_total_buy_amount_settle
               ,stock_type_en
               ,margin_switch
               ,product_type
               ,is_va_etf
               ,corp_action_value
               ,corp_action_init_margin
               ,corp_action_mainten_margin
               ,'{execution_date}'                                                                    AS ds
        FROM basic_join_sql a
        LEFT JOIN
        (
            SELECT replace(max(trade_date),'-','') as last_trade_date
                  ,fund_account
                  ,exchange_type
                  ,stock_code
            FROM {dwd}.{dwd_sas_trd_trade_view_for_app_di}
            WHERE ds <= '{execution_date}'
            group by fund_account, exchange_type, stock_code
        ) b
        ON a.fund_account = b.fund_account and a.exchange_type = b.exchange_type and a.stock_code = b.stock_code;
        """

        ####==========================================================================Code======================================================================================================####

        # Create temporary view
        spark.sql(all_holding).createOrReplaceTempView("all_holding")
        spark.sql(basic_join_sql).createOrReplaceTempView("basic_join_sql")

        # Load partition data
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")
        spark.sql(insert_sql)


if __name__ == '__main__':
    main()
