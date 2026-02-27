#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_daily_transcation_summary_v2_di.py
# Program Version       : V1.00
# Function Description  : ads_report_script
# Business Description  : NO.022 report for daily data
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2023-02-22
# Data Source           : dws_sas_trd_client_trade_success_detail_di,dwd_sas_acc_base_money_account_di,dwd_sas_pty_account_owner_di
# LOG                   :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_daily_transcation_summary_v2_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    target_table = "ads_sa_bss_report_daily_transcation_summary_v2_di"
    dws_sas_trd_client_trade_success_detail_di = "dws_sas_trd_client_trade_success_detail_di"
    # t_dws_adviser_bonus_amount = "dws_sas_trd_adviser_bonus_amount_di"
    dws_sas_pty_account_base_info_di = "dws_sas_pty_account_base_info_di"
    dws_sas_var_stock_price_inf_di = "dws_sas_var_stock_price_inf_di"
    dim_sa_pub_trade_date_df = "dim_sa_pub_trade_date_df"
    start_date = str(sys.argv[1])

    #获取沙股上一个交易日日期
    last_trade_date =spark.sql(f"""
        select max(trade_date) as last_trade_date
        from {dim}.{dim_sa_pub_trade_date_df}
        where trade_date< '{start_date}'
        and sa_trade_status <> '0'
        """).select("last_trade_date").rdd.max()[0]
    for execution_date in (start_date,last_trade_date):
####===================================================================Parameter==========================================================================================####
        insert_sql = f"""
        INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION(ds)
        SELECT  '{execution_date}'                                                                                  AS init_date
               ,date_format(t.balance_log_date,'yyyyMM')                                                            AS init_month
               ,date_format(t.balance_log_date,'yyyyMMdd')                                                          AS balance_log_date
               ,date_format(t.trade_date,'yyyyMMdd')                                                                AS trade_date
               ,date_format(t.clear_date,'yyyyMMdd')                                                                AS clear_date
               ,t.market
               ,IF(t.stock_type='OPTION','OPTION','STOCK')                                                       AS stock_type
               ,t.money_type
               ,C.account_owner_status                                                                              AS account_status
               ,CASE WHEN c.money_account_category = 1 THEN 'C'
                     WHEN c.money_account_category = 2 THEN 'M'
                     WHEN c.money_account_category = 3 THEN 'Comp'  ELSE null END                                   AS client_type
               ,t.entrust_bs
               ,CASE WHEN t.trade_platform = 0 THEN 'NOSETUP'
                     WHEN t.trade_platform = 1 THEN 'HKEX'
                     WHEN t.trade_platform = 2 THEN 'PHILLIP'
                     WHEN t.trade_platform = 3 THEN 'SSE'
                     WHEN t.trade_platform = 4 THEN 'SZSE'
                     WHEN t.trade_platform = 5 THEN 'IB'
                     WHEN t.trade_platform = 6 THEN 'VT'
                     WHEN t.trade_platform = 7 THEN 'LEK'
                     WHEN t.trade_platform = 12 then 'TDWUL'
                     WHEN t.trade_platform = 999 THEN 'COMMON'  ELSE null END                                           AS broker
               ,coalesce(SUM(t.gloss_amount) ,0)                                                                        AS gross_amount
               ,coalesce(SUM(t1.last_price * t.gloss_amount/t.average_price) ,0)                                        AS notional_amount
               ,0                                                                                                       AS net_interest_accrued
               ,coalesce(SUM(t.broker_commission),0)                                                                    AS broker_commission
               ,coalesce(SUM(t.fare0),0)                                                                                AS fare0
               ,coalesce(SUM(t.fare1),0)                                                                                AS fare1
               ,coalesce(SUM(t.fare2),0)                                                                                AS fare2
               ,coalesce(SUM(t.fare3),0)                                                                                AS fare3
               ,coalesce(SUM(t.fare4),0)                                                                                AS fare4
               ,coalesce(SUM(t.fare5),0)                                                                                AS fare5
               ,coalesce(SUM(t.fare6),0)                                                                                AS fare6
               ,coalesce(SUM(t.fare7),0)                                                                                AS fare7
               ,coalesce(SUM(t.fare8),0)                                                                                AS fare8
               ,coalesce(SUM(t.fare9),0)                                                                                AS fare9
               ,coalesce(SUM(t.farex),0)                                                                                AS farex
               ,coalesce(SUM(t.farey),0)                                                                                AS farey
               ,coalesce(SUM(t.settle_amount),0)                                                                        AS net_amount
               ,coalesce(SUM(t.adviser_amount),0)                                                                       AS ae_rebate    -- 经纪人返佣
               ,0                                                                                                       AS waved_charge
               ,nvl(SUM(t.fare0),0) + nvl(SUM(t.fare6),0)-nvl(SUM(t.broker_commission),0)-nvl(SUM(t.adviser_amount),0)  AS net_income
               ,coalesce(sum(trade_num) ,0)                                                                             AS trade_num
               ,'system'                                                                                                AS created_by
               ,'system'                                                                                                AS updated_by
               ,current_timestamp
               ,current_timestamp
               ,'{execution_date}'                                                                                      AS ds
        FROM
        (
            SELECT
                   balance as gloss_amount
                   ,ibond_interest
                   ,fare0
                   ,0 as broker_commission
                   ,fare1
                   ,fare2
                   ,fare3
                   ,fare4
                   ,fare5
                   ,fare6
                   ,fare7
                   ,fare8
                   ,fare9
                   ,farex
                   ,farey
                   ,clear_balance as settle_amount
                   ,client_id
                   ,account_owner_id
                   ,trade_platform
                   ,exchange_type as market
                   ,stock_code
                   ,if(stock_type=8192,split(stock_code,' ')[0],null) as option_stock_code
                   ,average_price
                   ,stock_type
                   ,money_type
                   ,CASE WHEN entrust_bs IN (1,3) THEN 'B'
                         WHEN entrust_bs IN (2,4) THEN 'S'  ELSE null END AS entrust_bs
                   ,balance_log_date
                   ,trade_date
                   ,clear_date
                   ,fund_account
                   ,0                                                       AS adviser_amount
                   ,entrust_cnt                                             AS trade_num
            FROM  {dws}.{dws_sas_trd_client_trade_success_detail_di}
            WHERE ds = '{execution_date}' and status in (1,5)
        ) t
        LEFT JOIN
        (
            SELECT  fund_account
                   ,money_account_category
                   ,owner_status as account_owner_status
            FROM {dws}.{dws_sas_pty_account_base_info_di}
            WHERE ds = '{execution_date}'
        ) c
        ON t.fund_account = c.fund_account
        LEFT JOIN
        (
            SELECT  stock_code
                   ,max(last_price) as  last_price
            FROM {dws}.{dws_sas_var_stock_price_inf_di}
            WHERE ds = '{execution_date}'
            group by stock_code
        ) t1
        on t.option_stock_code=t1.stock_code
        GROUP BY  t.balance_log_date
                 ,t.trade_date
                 ,t.clear_date
                 ,t.market
                 ,IF(t.stock_type='OPTION','OPTION','STOCK')
                 ,t.money_type
                 ,c.account_owner_status
                 ,c.money_account_category
                 ,t.entrust_bs
                 ,t.trade_platform;
        """
####=========================================================================Code======================================================================================================####
        #Create temporary view
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")

        #Load  data
        spark.sql(insert_sql)


if __name__ == '__main__':
    main()