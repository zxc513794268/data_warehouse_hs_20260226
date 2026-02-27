#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# Program Name          : ads_sa_bss_report_client_analysis_turnover_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : Saudi Arabia No.50 report
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Kaden
# Create Date           : 2023-07-01
# Data Source           : dws_sas_trd_client_trade_success_detail_di,dws_sas_ast_client_fund_inf_di,dws_sas_pty_account_base_info_di,dim_sa_pub_settle_exchange_rate_df,dim_sa_pub_trade_date_df,dws_sas_pty_user_info_df
# Log                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
import sys
from datetime import datetime, timedelta

def last_day_of_month(date_string):
    date = datetime.strptime(date_string, "%Y-%m-%d")
    next_month = date.replace(day=28) + timedelta(days=4)
    last_day = next_month - timedelta(days=next_month.day)
    return last_day.strftime("%Y-%m-%d")

def is_min_trade_date(trade_date,min_trade_date):
    if trade_date == min_trade_date:
        return True
    else:
        return False

def main():
    last_date = str(sys.argv[1])
    target_table = 'sahm_ads.ads_sa_bss_report_client_analysis_turnover_di'
    source_table = 'sahm_dws.dws_sas_trd_client_trade_success_detail_di'
    t_asset_money_balance_pat = 'sahm_dws.dws_sas_ast_client_fund_inf_di'
    t_account_base_info = 'sahm_dws.dws_sas_pty_account_base_info_di'
    t_exchange_rate = 'sahm_dim.dim_sa_pub_settle_exchange_rate_df'
    t_trade_date = 'sahm_dim.dim_sa_pub_trade_date_df'
    t_user_info = 'sahm_dws.dws_sas_pty_user_info_df'

    # Get the date of the first day of the month
    current_month_first_day = datetime.strptime(last_date,'%Y-%m-%d').replace(day = 1).strftime("%Y-%m-%d")

    with SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate() as spark:
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")

        # Get the previous Saudi trading date
        last_trade_date = spark.sql(f"""select max(trade_date) as last_trade_date from {t_trade_date} where trade_date < '{last_date}' and sa_trade_status <> '0'""").select("last_trade_date").rdd.max()[0]

        # Get the minimum trading date of the current month
        min_trade_date = spark.sql(f"""select min(trade_date) as first_trade_date from {t_trade_date} where trade_date <= '{last_date}' and trade_date >= '{current_month_first_day}' and sa_trade_status <> '0'""").select("first_trade_date").rdd.max()[0]

        # Determine if the date of execution is equal to the minimum trading date
        is_today_min_trade_date = is_min_trade_date(last_date,min_trade_date)

        for start_date in (last_trade_date, last_date):
            # If the execution date is not the minimum trading date of the current month, there is no need to re-run last month's data
            if start_date == last_trade_date and not is_today_min_trade_date:
                continue

            # Get the current year
            current_month_last_date = last_day_of_month(start_date)

            current_date = datetime.strptime(start_date, "%Y-%m-%d")
            current_year_start = current_date.replace(month = 1, day = 1).strftime("%Y-%m-%d")
            current_year_end = current_date.replace(month = 12,day = 31).strftime("%Y-%m-%d")

            # Get the previous year
            previous_year = current_date - timedelta(days = 365)
            previous_year_start = previous_year.replace(month = 1, day = 1).strftime("%Y-%m-%d")
            previous_year_end = previous_year.replace(month = 12,day = 31).strftime("%Y-%m-%d")

            # Get the current month in yyyy-MM format
            current_month_start = current_date.replace(day = 1).strftime("%Y-%m-%d")
            current_month_end = start_date

            # Get the previous month in yyyy-MM format
            last_month_date = current_date.replace(day = 1) - timedelta(days = 1)

            last_month_start = last_month_date.replace(day = 1).strftime("%Y-%m-%d")
            last_month_end = last_month_date.strftime("%Y-%m-%d")

            calculate_month = current_date.strftime("%Y-%m")

            # Get the rate
            # us_rate = spark.sql(f"""select rate from {t_exchange_rate} where balance_log_date <= '{start_date}' and exchange_rate_type = 2 and origin_money_type = 4 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1""").collect()[0].rate

            # hk_rate = spark.sql(f"""select rate from {t_exchange_rate} where balance_log_date <= '{start_date}' and exchange_rate_type = 2 and origin_money_type = 2 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1""").collect()[0].rate

            tmp_exchange_rate = f"""
            SELECT balance_log_date
                 , origin_currency
                 , rate
            FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
            WHERE balance_log_date <= '{last_date}'
              AND data_status = 1
              AND exchange_rate_type = 2
              AND calculate_method = 0
              AND dest_currency = 'SAR';
            """

            last_balance_log_date =spark.sql(f"""
            select max(trade_date) as last_trade_date
            from {t_trade_date}
            where trade_date <= '{start_date}'
            and (sa_trade_status <> '0' or us_trade_status <> '0')
            """).select("last_trade_date").rdd.max()[0]

            tmp_current_month_base_inf = f"""
            SELECT t.fund_account
                 , t.account_owner_id
                 , t.member_id
                 , `if`(t.money_type = 'SAR', 1, r.rate) * t.balance AS balance
                 , `if`(t.money_type = 'SAR', 1, r.rate) * t.fare0   AS fare0
            FROM {source_table} t
            LEFT JOIN tmp_exchange_rate r
            ON t.init_date = r.balance_log_date AND t.money_type = r.origin_currency
            WHERE t.balance_log_date >= '{current_month_start}'
              AND t.balance_log_date <= '{current_month_end}'
              AND t.fund_account IS NOT NULL
              AND t.account_owner_id IS NOT NULL
              AND t.member_id IS NOT NULL
            """

            tmp_last_month_base_inf = f"""
            SELECT t.fund_account
                 , t.account_owner_id
                 , t.member_id
                 , `if`(t.money_type = 'SAR', 1, r.rate) * t.balance AS balance
            FROM {source_table} t
            LEFT JOIN tmp_exchange_rate r
            ON t.init_date = r.balance_log_date AND t.money_type = r.origin_currency
            WHERE t.balance_log_date >= '{last_month_start}'
              AND t.balance_log_date <= '{last_month_end}'
              AND t.fund_account IS NOT NULL
              AND t.account_owner_id IS NOT NULL
              AND t.member_id IS NOT NULL
            """

            tmp_current_year_base_inf = f"""
            SELECT t.fund_account
                 , t.account_owner_id
                 , t.member_id
                 , `if`(t.money_type = 'SAR', 1, r.rate) * t.balance AS balance
                 , `if`(t.money_type = 'SAR', 1, r.rate) * t.fare0   AS fare0
            FROM {source_table} t
            LEFT JOIN tmp_exchange_rate r
            ON t.init_date = r.balance_log_date AND t.money_type = r.origin_currency
            WHERE t.balance_log_date >= '{current_year_start}'
              AND t.balance_log_date <= '{current_year_end}'
              AND t.fund_account IS NOT NULL
              AND t.account_owner_id IS NOT NULL
              AND t.member_id IS NOT NULL
            """

            tmp_last_year_base_inf = f"""
            SELECT t.fund_account
                 , t.account_owner_id
                 , t.member_id
                 , `if`(t.money_type = 'SAR', 1, r.rate) * t.balance AS balance
            FROM {source_table} t
                LEFT JOIN tmp_exchange_rate r
            ON t.init_date = r.balance_log_date AND t.money_type = r.origin_currency
            WHERE t.balance_log_date >= '{previous_year_start}'
              AND t.balance_log_date <= '{previous_year_end}'
              AND t.fund_account IS NOT NULL
              AND t.account_owner_id IS NOT NULL
              AND t.member_id IS NOT NULL
            """

            tmp_current_balance_inf = f"""
            SELECT f.fund_account
                 , `if`(f.money_type = 'SAR', 1, r.rate) * f.current_balance AS current_balance
            FROM {t_asset_money_balance_pat} f
            LEFT JOIN tmp_exchange_rate r
            ON f.init_date = r.balance_log_date AND f.money_type = r.origin_currency
            WHERE f.ds = '{last_balance_log_date}'
            """


            tmp_current_month_turnover_commission_inf = f"""
                    select
                    fund_account,
                    account_owner_id,
                    member_id,
                    sum(balance) as current_month_turnover,
                    sum(fare0) as monthly_commission,
                    '{start_date}' as calculate_date
                    from tmp_current_month_base
                    group by fund_account, account_owner_id, member_id
            """

            tmp_last_month_turnover_inf = f"""
                    select
                    fund_account,
                    account_owner_id,
                    member_id,
                    sum(balance) as pre_month_turnover,
                    '{start_date}' as caculate_date
                    from tmp_last_month_base
                    group by fund_account, account_owner_id, member_id
            """

            tmp_current_year_turnover_commission_inf = f"""
                    select
                    fund_account,
                    account_owner_id,
                    member_id,
                    sum(balance) as current_year_turnover,
                    sum(fare0) as current_year_commission,
                    '{start_date}' as caculate_date
                    from tmp_current_year_base
                    group by fund_account, account_owner_id, member_id
            """

            tmp_last_year_turnover_inf = f"""
                    select
                    fund_account,
                    account_owner_id,
                    member_id,
                    sum(balance) as last_year_turnover,
                    '{start_date}' as caculate_date
                    from tmp_last_year_base
                    group by fund_account, account_owner_id, member_id
            """

            tmp_current_month_balance_inf = f"""
                    select
                    fund_account,
                    sum(current_balance) as current_balance
                    from tmp_current_balance_base
                    group by fund_account
            """

            tmp_account_base_inf = f"""
                    select
                    fund_account,
                    money_account_category as account_type,
                    english_name
                    from {t_account_base_info}
                    where ds = '{start_date}'
            """

            tmp_user_base_inf = f"""
                    select
                    member_id,
                    client_type
                    from {t_user_info}
            """

            insert_sql=f'''
            INSERT OVERWRITE TABLE {target_table} partition(ds)
            SELECT /*+ COALESCE(2)  */
                t1.calculate_date as init_date
                ,'{calculate_month}' as calculate_month
                ,'{current_month_last_date}' as calculate_date
                ,t1.fund_account
                ,t1.account_owner_id
                ,t6.account_type
                ,t1.member_id
                ,t1.current_month_turnover
                ,t1.monthly_commission
                ,t2.pre_month_turnover
                ,t3.current_year_turnover
                ,t3.current_year_commission
                ,t4.last_year_turnover
                ,t5.current_balance
                ,t6.english_name
                ,t7.client_type
                ,'{current_month_last_date}' as ds
            FROM tmp_cmtc t1
            LEFT JOIN tmp_lmt t2 on t1.fund_account = t2.fund_account
            LEFT JOIN tmp_cytc t3 on t1.fund_account = t3.fund_account
            LEFT JOIN tmp_lyt t4 on t1.fund_account = t4.fund_account
            LEFT JOIN tmp_cmb t5 on t1.fund_account = t5.fund_account
            LEFT JOIN tmp_ab t6 on t1.fund_account = t6.fund_account
            LEFT JOIN tmp_ub t7 on t1.member_id = t7.member_id
            '''

            spark.sql(tmp_exchange_rate).createOrReplaceTempView("tmp_exchange_rate")
            spark.sql(tmp_current_month_base_inf).createOrReplaceTempView("tmp_current_month_base")
            spark.sql(tmp_last_month_base_inf).createOrReplaceTempView("tmp_last_month_base")
            spark.sql(tmp_current_year_base_inf).createOrReplaceTempView("tmp_current_year_base")
            spark.sql(tmp_last_year_base_inf).createOrReplaceTempView("tmp_last_year_base")
            spark.sql(tmp_current_balance_inf).createOrReplaceTempView("tmp_current_balance_base")

            spark.sql(tmp_current_month_turnover_commission_inf).createOrReplaceTempView("tmp_cmtc")
            spark.sql(tmp_last_month_turnover_inf).createOrReplaceTempView("tmp_lmt")
            spark.sql(tmp_current_year_turnover_commission_inf).createOrReplaceTempView("tmp_cytc")
            spark.sql(tmp_last_year_turnover_inf).createOrReplaceTempView("tmp_lyt")
            spark.sql(tmp_current_month_balance_inf).createOrReplaceTempView("tmp_cmb")
            spark.sql(tmp_account_base_inf).createOrReplaceTempView("tmp_ab")
            spark.sql(tmp_user_base_inf).createOrReplaceTempView("tmp_ub")

            spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
            spark.sql("set hive.exec.dynamic.partition = true")
            spark.sql(insert_sql)

if __name__ == '__main__':
    main()