#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_settlement_interest_summary_inf_qi.py
# Program Version       : V1.00
# Function Description  : ads层开发脚本
# Business Description  : 统一结单客户利息利率表
# Parameter Description :
# Execution Frequency   :QUARTER
# Author                : @Phil
# Create Date           : 2023-02-22
# Data Source           : dwd_mas_ast_asset_money_balance_pat_di,dwd_sas_agt_extended_interest_rate_di,dws_mas_pty_user_info_df,dim_sa_pub_trade_date_df
# Log                   :
# 2024-03-17  1.从用户ID粒度改为资金粒度
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime


def main():
    spark = SparkSession.builder.appName("ads_sa_settlement_interest_summary_inf_qi").enableHiveSupport().getOrCreate()

    # User-defined  variable
    target_table = "ads_sa_settlement_interest_summary_inf_qi"
    last_date = str(sys.argv[1])
    quarter_choose = str(sys.argv[2]) if len(sys.argv) > 2  else ''
    ads = 'sahm_ads'
    dws = 'sahm_dws'
    dwd = 'sahm_dwd'
    dim = 'sahm_dim'

    dwd_sas_ast_asset_money_balance_pat_di = 'dwd_sas_ast_asset_money_balance_pat_di'
    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'
    dwd_sas_agt_extended_interest_rate_di = 'dwd_sas_agt_extended_interest_rate_di'
    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'

    author = 'system'
    # last_mon_date-季结单所在季度最后一天,last_end_date-跑结单取数最后一个日期,last_summary_date-本次季节单上一份季度结单数据日期
    if quarter_choose == "cur":
        print("执行当前季度结单跑数")
        last_mon_date = spark.sql(f"select last_day(add_months(trunc('{last_date}','QUARTER'),2))  as last_mon_date  ").collect()[
            0].last_mon_date
        # 当前季度最近一个营业日
        last_end_date = last_date
    else:
        print("执行上一个季度结单跑数")
        last_mon_date = spark.sql(f"select date_sub(trunc('{last_date}','QUARTER'),1)  as last_mon_date  ").collect()[
            0].last_mon_date
        # 季度最后一个营业日
        last_end_date = spark.sql(
            f"SELECT max(trade_date)  as last_end_date from  {dim}.{dim_sa_pub_trade_date_df} where month_ed_date='{last_mon_date}' and (us_trade_status<>0 or sa_trade_status <> 0 or fund_trade_status <>0 )  ").collect()[
            0].last_end_date
    # last_balance_date-季结单最后一个营业日期
    last_balance_date = spark.sql(
        f"SELECT max(trade_date)  as last_balance_date from  {dim}.{dim_sa_pub_trade_date_df} where month_ed_date='{last_mon_date}' and (us_trade_status<>0 or sa_trade_status <> 0 or fund_trade_status <>0 )  ").collect()[
        0].last_balance_date
    # last_mon_date = spark.sql(f"select last_day(add_months('{last_date}',-1))  as last_mon_date  ").collect()[
    #     0].last_mon_date
    # last_end_date = spark.sql(
    #     f"SELECT max(trade_date)  as last_end_date from  {dim}.{dim_sa_pub_trade_date_df} where month_ed_date='{last_mon_date}' and (us_trade_status<>0 or sa_trade_status <> 0 or fund_trade_status<>0)  ").collect()[
    #     0].last_end_date

    extract_sql = f''' 
        INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION(ds)
        SELECT  '{last_mon_date}'                                   AS init_date
               ,'{last_balance_date}'                               AS statement_date
               ,asset_money_balance.fund_account                    AS capital_account
               ,user_info.member_id                                 AS member_id
               ,asset_money_balance.account_owner_id                AS client_id
               ,3                                                   AS statement_type
               ,nvl(asset_money_balance.currency,0)                 AS ccy
               ,0                                                   AS day_margin_interest_expense -- 当日融资利息支出 罚息+补充罚息
               ,0                                                   AS day_short_selling_interest_expense -- 当日沽空利息支出 沽空罚息+沽空补充罚息
               ,0                                                   AS accumulated_margin_interest_expense -- 融资利息支出
               ,0                                                   AS accumulated_short_selling_interest_expense --沽空利息支出
               ,0                                                   AS interest_income --利息收入
               ,0                                                   AS accumulated_interest_of_this_month --本月累计利息
               ,nvl(interest_rate.expanded_deposit_interest_rate,0) AS deposit_rate --存款利率
               ,nvl(interest_rate.interest_rate_within_mortgage,0)  AS loan_rate_below_margin --融资利率（于可抵押市值内）
               ,nvl(interest_rate.interest_rate_within_market,0)    AS loan_rate_below_market --融资利率（于市值内）
               ,nvl(interest_rate.interest_rate_without_market,0)   AS loan_rate_above_market --融资利率（于市值外）
               ,'{author}'
               ,'{author}'
               ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')
               ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')
               ,'{last_mon_date}'                                   AS ds
        FROM
        (
            SELECT  client_id
                   ,account_owner_id
                   ,fund_account
                   ,currency
                   ,MAX(interest_rate_id) interest_rate_id
            FROM {dwd}.{dwd_sas_ast_asset_money_balance_pat_di}
            WHERE ds = '{last_end_date}'
            GROUP BY  client_id
                     ,account_owner_id
                     ,fund_account
                     ,currency
        ) asset_money_balance
        LEFT JOIN
        (
            SELECT  id
                   ,expanded_deposit_interest_rate
                   ,interest_rate_within_mortgage
                   ,interest_rate_within_market
                   ,interest_rate_without_market
            FROM {dwd}.{dwd_sas_agt_extended_interest_rate_di}
            WHERE ds = '{last_end_date}'
            AND delete_flag = 0
        ) interest_rate
        ON interest_rate.id = asset_money_balance.interest_rate_id
        LEFT JOIN {dws}.{dws_sas_pty_user_info_df} user_info
        ON asset_money_balance.client_id = user_info.client_id
        where nvl(interest_rate.interest_rate_within_mortgage,0)<>0
        or nvl(interest_rate.interest_rate_within_market,0)<>0
        or nvl(interest_rate.interest_rate_without_market,0)<>0
    '''

    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(extract_sql)



main()
