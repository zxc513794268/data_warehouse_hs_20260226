#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_branch_holding_detail_pat_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : Saudi Arabia No.18 report
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Kaden
# Create Date           : 2023-04-01
# Data Source           : dws_sas_trd_branch_holding_detail_pat_jour_di,dim_sa_pub_settle_exchange_rate_df,dwd_sas_agt_settle_margin_ratio_di,dim_sa_pub_stock_basic_inf_df,dwd_sas_var_us_option_info_df,dws_sas_var_stock_price_inf_di,dws_sas_pty_account_base_info_di,dws_sas_ast_client_stock_inf_di,dim_sa_pub_trade_date_df
# Log                   :
#**************************************************************************************************

from pyspark.sql import SparkSession
import sys
import datetime

def main():
    last_date = str(sys.argv[1])
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    dim = 'sahm_dim'
    target_table = 'sahm_ads.ads_sa_bss_report_branch_holding_detail_pat_di'
    source_table = 'sahm_dws.dws_sas_trd_branch_holding_detail_pat_jour_di'
    t_dim_settle_exchange_rate = 'sahm_dim.dim_sa_pub_settle_exchange_rate_df'
    t_dwd_settle_margin_ratio = 'sahm_dwd.dwd_sas_agt_settle_margin_ratio_di'
    t_dwd_security_basic_info = 'sahm_dim.dim_sa_pub_stock_basic_inf_df'
    t_dwd_us_option_info = 'sahm_dwd.dwd_sas_var_us_option_info_df'
    t_stock_price_info = 'sahm_dws.dws_sas_var_stock_price_inf_di'
    t_account_base_info = 'sahm_dws.dws_sas_pty_account_base_info_di'
    t_security_holding_pat = 'sahm_dws.dws_sas_ast_client_stock_inf_di'


    with SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate() as spark:
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")

        # Get the rate
        us_rate = spark.sql(f"""select rate from sahm_dim.dim_sa_pub_settle_exchange_rate_df where balance_log_date <= '{last_date}' and exchange_rate_type = 2 and origin_money_type = 4 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1""").collect()[0].rate

        hk_rate = spark.sql(f"""select rate from sahm_dim.dim_sa_pub_settle_exchange_rate_df where balance_log_date <= '{last_date}' and exchange_rate_type = 2 and origin_money_type = 2 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1""").collect()[0].rate



        tmp_branch_holding_detail_inf = f"""
        select
          '' as id,
          report_date,
          trade_date,
          account_owner_id,
          asset_account_id,
          fund_account,
          client_name,
          wht_rate,
          client_category,
          currency,
          stock_code,
          stock_name,
          stock_type,
          market,
          account_status,
          sum(current_share) AS current_share,
          sum(holding) AS holding,
          sum(underdue) AS underdue,
          sum(net_holding) AS net_holding,
          sum(unavailability) AS unavailability,
          sum(available) AS available,
          market_price,
          sum(net_stock_market_value) AS net_stock_market_value,
          sum(stock_market_value) AS stock_market_value,
          fx_rate,
          custodian_id,
          custodian,
          sub_custodian,
          trade_platform,
          suspend_status,
          shortable,
          sum(inflated_share) AS inflated_share,
          statement_category,
          balance_log_date,
          branch_id,
          account_number,
          ds
        from (
                select
                concat(a.market,'-',a.id) as id,
                '{last_date}' as report_date,
                a.trade_date as trade_date,
                a.account_owner_id as account_owner_id,
                a.asset_account_id as asset_account_id,
                a.fund_account as fund_account,
                e.english_name as client_name,
                e.wht_rate as wht_rate,
                case when e.money_account_category = 3 then fund_inf.money_account_category else e.money_account_category end as client_category,
                a.money_type as currency,
                a.stock_code as stock_code,
                b.stock_name_en as stock_name,
                b.stock_type as stock_type,
                a.market as market,
                g.account_status as account_status,
                coalesce(b.current_quantity, 0) as current_share,
                coalesce(a.settle_quantity, 0) as holding,
                (a.settle_t1_quantity + a.settle_t2_quantity + a.settle_tn_quantity + a.settle_overdue_quantity) as underdue,
                (a.settle_quantity + a.settle_t1_quantity + a.settle_t2_quantity + a.settle_tn_quantity + a.settle_overdue_quantity) as net_holding,
                case
                    when b.position_status = 2 then 0
                    when b.position_status != 2 and g.account_status = 2 then (a.settle_quantity + a.settle_t1_quantity + a.settle_t2_quantity + a.settle_tn_quantity + a.settle_overdue_quantity)
                    when b.position_status != 2 and g.account_status != 2 then (b.law_freeze_balance_share + b.other_freeze_balance_share - b.inflated_share)
                end as unavailability,
                case
                    when g.account_status = 2 then 0
                    when g.account_status != 2 and b.position_status = 2 then (a.settle_quantity + a.settle_t1_quantity + a.settle_t2_quantity + a.settle_tn_quantity + a.settle_overdue_quantity + b.inflated_share)
                    when g.account_status != 2 and b.position_status != 2 then (a.settle_quantity + a.settle_t1_quantity + a.settle_t2_quantity + a.settle_tn_quantity + a.settle_overdue_quantity + b.inflated_share - b.other_freeze_balance_share - b.law_freeze_balance_share)
                end as available,
                f.last_price as market_price,
                case
                    when d.status = 2 and d.suspend_days > 3 then 0
                    when d.status = 4 and d.suspend_days > 3 then 0
                    when d.status = 5 and d.suspend_days > 3 then 0
                    else (f.last_price * (a.settle_quantity + a.settle_t1_quantity + a.settle_t2_quantity + a.settle_tn_quantity + a.settle_overdue_quantity))
                end as net_stock_market_value,
                case
                    when d.status = 2 and d.suspend_days > 3 then 0
                    when d.status = 4 and d.suspend_days > 3 then 0
                    when d.status = 5 and d.suspend_days > 3 then 0
                    else (f.last_price * a.settle_quantity)
                end as stock_market_value,
                case
                    when a.market = 1 then '{hk_rate}'
                    when a.market = 2 then '{us_rate}'
                end as fx_rate,
                a.custodian_id as custodian_id,
                a.custodian_name as custodian,
                a.branch_name as sub_custodian,
                CASE WHEN (((a.market = 2) AND (specific.id IS NOT NULL)) OR (a.market != 2)) THEN b.trade_platform ELSE 0 END AS trade_platform,
                case
                    when d.status = 2 and d.suspend_days > 3 then concat('Trade Suspended on ',d.suspend_date,' > 3days')
                    when d.status = 4 and d.suspend_days > 3 then concat('Trade Suspended on ',d.suspend_date,' > 3days')
                    when d.status = 5 and d.suspend_days > 3 then concat('Trade Suspended on ',d.suspend_date,' > 3days')
                    when d.status = 2 and d.suspend_days <= 3 then concat('Trade Suspended on ',d.suspend_date,' <= 3days')
                    when d.status = 4 and d.suspend_days <= 3 then concat('Trade Suspended on ',d.suspend_date,' <= 3days')
                    when d.status = 5 and d.suspend_days <= 3 then concat('Trade Suspended on ',d.suspend_date,' <= 3days')
                end as suspend_status,
                case
                    when c.short_switch is null then 'N'
                    when c.short_switch = -1 then 'N'
                    else 'Y'
                end as shortable,
                b.inflated_share as inflated_share,
                g.statement_category as statement_category,
                a.balance_log_date as balance_log_date,
                a.branch_id as branch_id,
                CASE
                  WHEN (special.account_number IS NOT NULL) THEN special.account_number
                  WHEN (special_1.account_number IS NOT NULL) THEN special_1.account_number
                  ELSE fix_account.account_number
                END AS account_number,
                a.ds as ds
                from (select * from sahm_dws.dws_sas_trd_branch_holding_detail_pat_jour_di where ds = '{last_date}') a
                left join (select * from sahm_dws.dws_sas_ast_client_stock_inf_di where ds = '{last_date}') b on b.asset_account_id = a.asset_account_id and b.account_owner_id = a.account_owner_id and b.stock_code = a.stock_code
                left join (SELECT
                              t1.id AS id,
                              t1.stock_id AS stock_id,
                              t1.short_switch AS short_switch,
                              t1.ds AS ds
                          FROM sahm_dwd.dwd_sas_agt_settle_margin_ratio_di t1
                          JOIN (
                              SELECT
                                  MAX(id) AS max_id,
                                  stock_id
                              FROM sahm_dwd.dwd_sas_agt_settle_margin_ratio_di
                              WHERE data_status = 1 AND mode_type = 1 AND ds = '{last_date}'
                              GROUP BY stock_id
                          ) AS t2 ON t1.id = t2.max_id AND t1.stock_id = t2.stock_id
                          WHERE t1.data_status = 1 AND t1.mode_type = 1 AND t1.ds = '{last_date}'
                          ORDER BY t1.stock_id DESC) c on c.stock_id = a.stock_id
                left join (select * from sahm_dim.dim_sa_pub_stock_basic_inf_df where ds = '{last_date}') d on d.stock_code = a.stock_code and d.exchange_type = a.exchange_type
                left join (select * from sahm_dws.dws_sas_pty_account_base_info_di where ds = '{last_date}') e on e.fund_account = a.fund_account
                left join (select * from sahm_dws.dws_sas_var_stock_price_inf_di where ds = '{last_date}') f on f.stock_code = a.stock_code and f.market_type = a.exchange_type
                left join sahm_dwd.dwd_sas_acc_asset_account_df g on g.id = a.asset_account_id
                left join (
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
                    sahm_dwd.dwd_sas_pty_fix_account_df
                  WHERE
                    (status != -99)
                    AND (side > 0)
                    AND (option_call_side = 0)
                    AND (option_put_side = 0)
                ) fix_account
                on
                  e.money_account_category = fix_account.account_category
                  AND a.custodian_id = fix_account.custodian_id
                  AND e.wht_rate = fix_account.wht_rate
                  AND (a.market = fix_account.market)
                  AND a.branch_id = fix_account.branch_id
                LEFT JOIN (
                  SELECT
                    MARKET,
                    CASE WHEN ( ACCOUNT_NUMBER IS NULL ) THEN '' ELSE ACCOUNT_NUMBER END AS ACCOUNT_NUMBER,
                    ACCOUNT_CATEGORY,
                    WHT_RATE,
                    BASE_MONEY_ACCOUNT_ID,
                    ASSET_ACCOUNT_ID,
                    stock_type,
                    stock_code,
                    SIDE,
                    OPTION_CALL_SIDE,
                    OPTION_PUT_SIDE,
                    CUSTODIAN_ID,
                    BRANCH_ID
                  FROM
                    sahm_dwd.dwd_sas_acc_fix_account_special_df
                  WHERE
                    status != -99
                    AND side > 0
                    AND option_call_side = 0
                    AND option_put_side = 0
                ) special
                ON
                  e.money_account_category = special.ACCOUNT_CATEGORY
                  and a.custodian_id = special.CUSTODIAN_ID
                  and (e.wht_rate = special.WHT_RATE)
                  and (a.market = special.MARKET)
                  and a.branch_id = special.BRANCH_ID
                  and a.asset_account_id = special.ASSET_ACCOUNT_ID
                  and a.fund_account = special.BASE_MONEY_ACCOUNT_ID
                  and a.stock_code = special.stock_code
                LEFT JOIN (
                  SELECT
                    MARKET,
                    CASE WHEN ( ACCOUNT_NUMBER IS NULL ) THEN '' ELSE ACCOUNT_NUMBER END AS ACCOUNT_NUMBER,
                    ACCOUNT_CATEGORY,
                    WHT_RATE,
                    BASE_MONEY_ACCOUNT_ID,
                    ASSET_ACCOUNT_ID,
                    stock_type,
                    stock_code,
                    SIDE,
                    OPTION_CALL_SIDE,
                    OPTION_PUT_SIDE,
                    CUSTODIAN_ID,
                    BRANCH_ID
                  FROM
                    sahm_dwd.dwd_sas_acc_fix_account_special_df
                  WHERE
                    status != -99
                    AND side > 0
                    AND option_call_side = 0
                    AND option_put_side = 0
                    AND (stock_code IS NULL or stock_code = '')
                ) special_1
                ON
                  e.money_account_category = special_1.ACCOUNT_CATEGORY
                  and a.custodian_id = special_1.CUSTODIAN_ID
                  and (e.wht_rate = special_1.WHT_RATE)
                  and (a.market = special_1.MARKET)
                  and a.branch_id = special_1.BRANCH_ID
                  and a.asset_account_id = special_1.ASSET_ACCOUNT_ID
                  and a.fund_account = special_1.BASE_MONEY_ACCOUNT_ID
                  and b.stock_type = special_1.stock_type
                LEFT JOIN (
                  SELECT
                    id,
                    code
                  FROM
                    sahm_dwd.dwd_sas_var_security_basic_info_specific_df
                  WHERE
                    DELETED = 0
                ) specific ON a.stock_code = specific.code
                LEFT JOIN (
                  SELECT
                    fund_account,
                    money_type,
                    money_account_category
                  FROM
                    sahm_dws.dws_sas_ast_client_fund_inf_di
                  WHERE
                    ds = '{last_date}'
                ) fund_inf
                ON
                  a.currency = fund_inf.money_type
                  and a.fund_account = fund_inf.fund_account
        ) tmp
        GROUP BY
            report_date,
            asset_account_id,
            stock_code,
            fund_account,
            currency,
            trade_date,
            account_owner_id,
            client_name,
            wht_rate,
            client_category,
            stock_name,
            stock_type,
            market,
            account_status,
            market_price,
            fx_rate,
            custodian_id,
            custodian,
            sub_custodian,
            trade_platform,
            suspend_status,
            shortable,
            balance_log_date,
            statement_category,
            account_number,
            branch_id,
            ds
        """

        print(tmp_branch_holding_detail_inf)

        spark.sql(f"insert overwrite table {target_table} partition(ds)"
                  + "\n"
                  + tmp_branch_holding_detail_inf)

if __name__ == '__main__':
    main()