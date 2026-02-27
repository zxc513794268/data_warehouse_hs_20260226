#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : dws_sas_ast_client_fund_inf_di.py
# Program Version       : V1.00
# Function Description  : dws层开发脚本
# Business Description  : 客户资金表
# Parameter Description :
# Execution Frequency   ：day
# Author                : junpeng.quan
# Create Date           : 2023/3/9
# Data Source           : "dim_sa_pub_trade_date_df", "dim_sa_pub_settle_exchange_rate_df", "dws_sas_pty_account_base_info_di", "dwd_sas_ast_asset_money_balance_pat_di", "dws_sas_ast_client_stock_inf_di", "dwd_sas_pty_account_owner_di", "dwd_sas_ast_margin_contract_di"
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
    FROM
    (
        SELECT  trade_date
               ,row_number() over(order by trade_date desc) AS rn
        FROM {db_name}.{tbl_name}
        WHERE trade_date <= '{date}'
        AND (sa_trade_status = 1 or us_trade_status = 1) 
    );
    """)

    biz_date = trade_date_df.first().biz_date
    pre_biz_date = trade_date_df.first().pre_biz_date
    return biz_date, pre_biz_date


def date_range(str_from, str_to, format='%Y-%m-%d'):
    """日期generator"""
    dfrom = datetime.datetime.strptime(str_from, format)
    dto = datetime.datetime.strptime(str_to, format)
    while dfrom <= dto:
        yield dfrom
        dfrom += datetime.timedelta(1)


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_ast_client_fund_inf_di").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter ===================================================================================================####

    # User-defined  variable
    execution_date = sys.argv[1]
    dwd = "sahm_dwd"
    dws = "sahm_dws"
    dim = "sahm_dim"
    target_table = "dws_sas_ast_client_fund_inf_di"
    dim_sa_pub_trade_date_df = "dim_sa_pub_trade_date_df"
    dim_sa_pub_settle_exchange_rate_df = "dim_sa_pub_settle_exchange_rate_df"
    dwd_sas_acc_base_money_account_di = "dwd_sas_acc_base_money_account_di"
    dwd_sas_ast_asset_money_balance_pat_di = "dwd_sas_ast_asset_money_balance_pat_di"
    dws_sas_ast_client_stock_inf_di = "dws_sas_ast_client_stock_inf_di"
    dwd_sas_pty_account_owner_di = "dwd_sas_pty_account_owner_di"
    dwd_sas_agt_margin_contract_di = "dwd_sas_agt_margin_contract_di"
    dwd_sas_agt_record_date_change_log_di = "dwd_sas_agt_record_date_change_log_di"

    # Query variable
    biz_date, pre_biz_date = get_biz_date(spark, dim, dim_sa_pub_trade_date_df, execution_date)
    for date in date_range(pre_biz_date, execution_date):
        execution_date = date.strftime('%Y-%m-%d')
        business_date = get_biz_date(spark, dim, dim_sa_pub_trade_date_df, execution_date)[0]

        ####=========================================================================SQL====================================================================================================####

        # 拿出截至当天最新汇率
        tmp_exchange_rate = f"""
        SELECT  origin_currency
               ,max_by(rate,id)   AS rate 
        FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
        WHERE balance_log_date = '{execution_date}'
        AND exchange_rate_type = 2
        AND calculate_method = 0
        AND dest_currency = 'SAR'
        GROUP BY  origin_currency
                 ,dest_currency
        UNION ALL 
        SELECT 'SAR' AS origin_currency
              ,1     AS rate;
        """

        # 账户基础信息
        tmp_account_basic_info = f"""
        SELECT bma.id                                                                    AS fund_account
             , ao.purchase_power_flag
             , mc.margin_status
             , CASE
                   WHEN bma.money_account_category = 2 THEN 1
                   WHEN bma.money_account_category = 3 AND
                        (mc.margin_status_flag = 1 OR mc.facade_margin_flag = 1) AND
                         mc.special_margin_account_flag = 0 THEN 1
                   ELSE 0 END                                                            AS margin_mode
             , mc.special_margin_account_flag
        FROM (
                 SELECT id
                      , account_owner_id
                      , money_account_category
                 FROM {dwd}.{dwd_sas_acc_base_money_account_di}
                 WHERE ds = '{execution_date}'
             ) bma
        LEFT JOIN (
                      SELECT id
                           , purchase_power_flag
                      FROM {dwd}.{dwd_sas_pty_account_owner_di}
                      WHERE ds = '{execution_date}'
                  ) ao
        ON bma.account_owner_id = ao.id
        LEFT JOIN
        (
            SELECT base_money_account_id
                 , MAX_BY(margin_status, id)                    AS margin_status
                 , MAX_BY(facade_margin_flag, id)               AS facade_margin_flag
                 , MAX(IF(margin_status IN (2, 3, 4, 8), 1, 0)) AS margin_status_flag
                 , MAX_BY(special_margin_account_flag, id)      AS special_margin_account_flag
            FROM {dwd}.{dwd_sas_agt_margin_contract_di}
            WHERE ds = '{execution_date}'
              AND delete_flag = 1 -- 未删除
              AND DATE_FORMAT('{execution_date}', 'yyyyMMdd') BETWEEN margin_start_date AND COALESCE(
                    DATE_FORMAT(margin_rescind_date, 'yyyyMMdd'), margin_end_date)
            GROUP BY base_money_account_id
        ) mc
        ON bma.id = mc.base_money_account_id
        """

        # 客户资金余额
        tmp_money_balance_pat = f"""
        SELECT  client_id
               ,fund_account
               ,currency
               ,money_current_balance
               ,money_out_freeze_amount
               ,law_freeze_asset_balance
               ,other_freeze_asset_balance
               ,money_out_today
               ,money_in_today
               ,penalty
               ,short_penalty
               ,inflated_amount
               ,credit_limit
               ,margin_limit
               ,credit_limit_expiry_date
               ,margin_limit_expiry_date
               ,need_settle_in_from_party
               ,money_holding_balance
               ,cost_fee_today
               ,interest_rate_id
               ,settle_t1_amount
               ,settle_t2_amount
               ,trade_netting_amount
               ,create_time_utc
               ,update_time_utc
               ,balance_log_date
               ,from_source_id
               ,account_owner_id
               ,verify_md5
               ,flag_bit
               ,clearing_current_balance
               ,third_party_buy_power
               ,base_money_account_id
               ,margin_type
               ,margin_contract_id
               ,margin_trade_limit
        FROM {dwd}.{dwd_sas_ast_asset_money_balance_pat_di}
        WHERE ds = '{business_date}';
        """

        # 客户持仓汇总数据
        tmp_stock_summary = f"""
        SELECT  s.stock_account                           AS fund_account
               ,s.money_type
               ,SUM(case WHEN grouping_id(s.stock_account,s.money_type) = 0 AND s.position_status = 1 THEN s.market_value WHEN grouping_id(s.stock_account,s.money_type) = 1 AND s.position_status = 1 THEN e.rate * s.market_value else 0 end) AS long_market_value
               ,SUM(case WHEN grouping_id(s.stock_account,s.money_type) = 0 AND s.position_status = 2 THEN s.market_value WHEN grouping_id(s.stock_account,s.money_type) = 1 AND s.position_status = 2 THEN e.rate * abs(s.market_value) else 0 end) AS short_market_value
               ,SUM(case WHEN grouping_id(s.stock_account,s.money_type) = 0 AND s.position_status = 1 THEN s.margin_value WHEN grouping_id(s.stock_account,s.money_type) = 1 AND s.position_status = 1 THEN e.rate * s.margin_value else 0 end) AS margin_value
               ,SUM(case WHEN grouping_id(s.stock_account,s.money_type) = 0 AND s.position_status IN (1,2) THEN abs(s.margin_init_amount) WHEN grouping_id(s.stock_account,s.money_type) = 1 AND s.position_status IN (1,2) THEN e.rate * abs(s.margin_init_amount) else 0 end) AS margin_init_amount
               ,grouping_id(s.stock_account,s.money_type) AS group_id
        FROM
        (
            SELECT  stock_account
                   ,money_type
                   ,position_status
                   ,market_value
                   ,margin_init_amount
                   ,margin_value
            FROM {dws}.{dws_sas_ast_client_stock_inf_di}
            WHERE ds = '{execution_date}' 
        ) s
        LEFT JOIN tmp_exchange_rate e
        ON s.money_type = e.origin_currency
        GROUP BY
        GROUPING SETS((s.stock_account, s.money_type), (s.stock_account));
        """

        # 客户资金余额汇总数据
        tmp_money_balance_summary = f"""
        SELECT  m.fund_account
               ,m.currency                 AS money_type
               ,SUM(CASE WHEN GROUPING_ID(m.fund_account,m.currency) = 0 THEN m.money_current_balance WHEN GROUPING_ID(m.fund_account,m.currency) = 1 THEN e.rate * m.money_current_balance ELSE 0 END ) AS money_current_balance -- 当前余额
               ,SUM(CASE WHEN GROUPING_ID(m.fund_account,m.currency) = 0 THEN m.penalty WHEN GROUPING_ID(m.fund_account,m.currency) = 1 THEN e.rate * m.penalty ELSE 0 END ) AS penalty -- 融资罚息
               ,SUM(CASE WHEN GROUPING_ID(m.fund_account,m.currency) = 0 THEN m.short_penalty WHEN GROUPING_ID(m.fund_account,m.currency) = 1 THEN e.rate * m.short_penalty ELSE 0 END ) AS short_penalty -- 融卷罚息
               ,SUM(CASE WHEN GROUPING_ID(m.fund_account,m.currency) = 0 THEN m.inflated_amount WHEN GROUPING_ID(m.fund_account,m.currency) = 1 THEN e.rate * m.inflated_amount ELSE 0 END ) AS inflated_amount -- 虚增资金
               ,GROUPING_ID(m.fund_account,m.currency) AS group_id
        FROM tmp_money_balance_pat m
        LEFT JOIN tmp_exchange_rate e
        ON m.currency = e.origin_currency
        GROUP BY
        GROUPING SETS((m.fund_account, m.currency), (m.fund_account));
        """

        # 追收保证金(非统一)
        tmp_margin_call = f"""
        SELECT  fund_account
               ,money_type
               ,net_equity
               ,net_equity_int
               ,GREATEST(COALESCE(margin_init_amount,0) - COALESCE(net_equity,0) - COALESCE(inflated_amount,0),0)     AS margin_call
               ,GREATEST(COALESCE(margin_init_amount,0) - COALESCE(net_equity_int,0) - COALESCE(inflated_amount,0),0) AS margin_call_penalty
        FROM
        (
            SELECT  a.fund_account
                   ,b.money_type
                   ,b.inflated_amount -- 虚增资金 
                   ,COALESCE(b.money_current_balance,0) + COALESCE(c.long_market_value,0) - ABS(COALESCE(c.short_market_value,0)) AS net_equity -- 净值资产nav 
                   ,COALESCE(b.money_current_balance,0)-COALESCE(b.penalty,0) - COALESCE(b.short_penalty,0) + COALESCE(c.long_market_value,0) - ABS(COALESCE(c.short_market_value,0)) AS net_equity_int -- 带int的nav 
                   ,COALESCE(c.margin_init_amount,0)                                                                              AS margin_init_amount -- 总初始保证金 
            FROM tmp_account_basic_info a
            INNER JOIN tmp_money_balance_summary b
            ON a.fund_account = b.fund_account AND b.group_id = 0
            LEFT JOIN tmp_stock_summary c
            ON a.fund_account = c.fund_account AND b.money_type = c.money_type AND c.group_id = 0
        );
        """

        insert_sql = f"""
        INSERT OVERWRITE TABLE {dws}.{target_table} PARTITION(ds)
        SELECT  '{execution_date}'                         AS init_date
               ,a.client_id
               ,a.fund_account
               ,b.purchase_power_flag
               ,a.currency                                 AS money_type
               ,a.money_current_balance                    AS current_balance
               ,a.money_out_freeze_amount
               ,a.law_freeze_asset_balance
               ,a.other_freeze_asset_balance
               ,a.money_out_today
               ,a.money_in_today
               ,a.penalty
               ,a.short_penalty
               ,a.inflated_amount
               ,a.credit_limit
               ,a.margin_limit
               ,cast(a.credit_limit_expiry_date AS string) AS credit_limit_expiry_date
               ,cast(a.margin_limit_expiry_date AS string) AS margin_limit_expiry_date
               ,a.need_settle_in_from_party
               ,a.money_holding_balance
               ,a.cost_fee_today
               ,a.interest_rate_id
               ,a.settle_t1_amount
               ,a.settle_t2_amount
               ,a.trade_netting_amount
               ,c.margin_call
               ,c.margin_call_penalty
               ,null                  AS margin_call_unify
               ,null                  AS margin_call_penalty_unify
               ,current_timestamp()
               ,current_timestamp()
               ,a.balance_log_date
               ,a.from_source_id
               ,a.account_owner_id
               ,a.verify_md5
               ,a.flag_bit
               ,a.clearing_current_balance
               ,a.third_party_buy_power
               ,a.base_money_account_id
               ,a.margin_type
               ,a.margin_contract_id
               ,a.margin_trade_limit
               ,b.margin_status
               ,c.net_equity        AS nav
               ,c.net_equity_int    AS nav_int
               ,if(b.margin_mode = 1, 2, 1)                AS  money_account_category
               ,b.margin_mode
               ,b.special_margin_account_flag
               ,'{execution_date}'                         AS ds
        FROM tmp_money_balance_pat a
        LEFT JOIN tmp_account_basic_info b
        ON a.fund_account = b.fund_account
        LEFT JOIN tmp_margin_call c
        ON a.fund_account = c.fund_account AND a.currency = c.money_type; 
        """

        ####==========================================================================Code======================================================================================================####

        # Create temporary view
        spark.sql(tmp_exchange_rate).createOrReplaceTempView("tmp_exchange_rate")
        spark.sql(tmp_account_basic_info).createOrReplaceTempView("tmp_account_basic_info")
        spark.sql(tmp_money_balance_pat).createOrReplaceTempView("tmp_money_balance_pat")
        spark.sql(tmp_stock_summary).createOrReplaceTempView("tmp_stock_summary")
        spark.sql(tmp_money_balance_summary).createOrReplaceTempView("tmp_money_balance_summary")
        spark.sql(tmp_margin_call).createOrReplaceTempView("tmp_margin_call")

        # Load partition data
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")
        spark.sql(insert_sql)


if __name__ == '__main__':
    main()
