#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : dws_sas_ast_client_penalty_inf_di.py
# Program Version       : V1.00
# Function Description  : dws_script
# Business Description  : 用户罚息表
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           :  2023-04-18
# Data Source           : dwd_sas_ast_customer_interest_log_di,dwd_sas_pty_member_df,dwd_sas_acc_customer_fund_account_df，dwd_sas_agt_extended_interest_rate_di
# Log                   :
#**************************************************************************************************

from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("dws_sas_ast_client_penalty_inf_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    start_date = str(sys.argv[1])
    dws = "sahm_dws"
    dwd = "sahm_dwd"
    dim = "sahm_dim"
    t_target = 'dws_sas_ast_client_penalty_inf_di'
    t_source = 'dwd_sas_ast_customer_interest_log_di'
    #华盛号获取
    t_hsNo = 'dwd_sas_pty_member_df'
    #BSS客户号&用户id获取
    t_account ='dwd_sas_acc_customer_fund_account_df'
    #rate info
    t_rate = 'dwd_sas_agt_extended_interest_rate_di'
####=========================================================================SQL==========================================================================================####
    # account_category:1--cash,2--margin
    sql_01 = f"""SELECT
                    client_id
                    ,account_owner_id
                    ,fund_account
                    ,account_category
                    ,currency
                    ,rate_id
                    ,sum(auto_principal)        as auto_principal
                    ,sum(adjust_principal)      as adjust_principal
                    ,sum(auto_penalty)          as auto_penalty
                    ,sum(adjust_penalty)        as adjust_penalty
                    ,sum(auto_short_penalty)    as auto_short_penalty
                    ,sum(adjust_short_penalty)  as adjust_short_penalty
                    ,nvl(case when account_category=1
                             then (sum(auto_penalty)+sum(adjust_penalty)+sum(auto_short_penalty)+sum(adjust_short_penalty)) end,0) as cash_penalty
                    ,nvl(case when account_category=2
                             then (sum(auto_penalty)+sum(adjust_penalty)+sum(auto_short_penalty)+sum(adjust_short_penalty)) end,0) as margin_penalty
                    ,nvl(sum(auto_interest),0)  as interest_income   -- 利息
                from {dwd}.{t_source}
                where ds = '{start_date}'
                and status <> -99
                group by client_id,account_owner_id,fund_account,account_category,currency,rate_id
            """
    # 本月累计利息收入
    # interest_income of month
    sql_03 = f"""SELECT
                    client_id
                    ,account_owner_id
                    ,fund_account
                    ,account_category
                    ,currency
                    ,rate_id
                    ,nvl(sum(auto_interest),0) as auto_month_interest
                    from {dwd}.{t_source}
                where ds>=trunc('{start_date}','MM')
                AND ds<='{start_date}'
                and status <> -99
                group by client_id,account_owner_id,fund_account,account_category,currency,rate_id
    """
    #data insert
    insert_sql = f"""insert overwrite table {dws}.{t_target} partition(ds='{start_date}')
                     select
                             '{start_date}' init_date
                             ,t2.member_id
                             ,t1.client_id
                             ,t.hs_no
                             ,t1.account_owner_id
                             ,t1.fund_account
                             ,t1.account_category
                             ,t1.currency       as money_type
                             ,t1.rate_id
                             ,t1.auto_principal
                             ,t1.adjust_principal
                             ,t1.auto_penalty
                             ,t1.adjust_penalty
                             ,t1.auto_short_penalty
                             ,t1.adjust_short_penalty
                             ,t1.cash_penalty
                             ,t1.margin_penalty
                             ,t1.interest_income
                             ,nvl(t3.auto_month_interest,0)             as accumulated_interest_of_this_month
                             ,nvl(t4.expanded_deposit_interest_rate,0)  as deposit_rate
                             ,nvl(t4.interest_rate_within_mortgage,0)   as loan_rate_below_margin
                             ,nvl(t4.interest_rate_within_market,0)     as loan_rate_below_exchange_type
                             ,nvl(t4.interest_rate_without_market,0)    as loan_rate_above_exchange_type
                             ,now()
                             ,now()
                     from tmp_01 t1
                     left join
                     (
                      select
                             member_id
                            ,max(bss_account) as account_owner_id
                      from {dwd}.{t_account}
                      group by  member_id
                     ) t2 on t1.account_owner_id = t2.account_owner_id
                     left join {dwd}.{t_hsNo} t on t2.member_id=t.id
                     left join tmp_03 t3
                     on t1.account_owner_id = t3.account_owner_id
                     and t1.fund_account = t3.fund_account
                     and t1.account_category = t3.account_category
                     and t1.currency  = t3.currency
                     and t1.rate_id = t3.rate_id
                     left join
                     (select id
                             ,expanded_deposit_interest_rate
                             ,interest_rate_within_mortgage
                             ,interest_rate_within_market
                             ,interest_rate_without_market
                      from {dwd}.{t_rate}
                      where ds='{start_date}'
                      and delete_flag=0
                     ) t4 on t1.rate_id=t4.id
    """
####======================================================================Code======================================================================================================####
    #创建临时表
    #Create temporary view
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(sql_01).createOrReplaceTempView("tmp_01")
#     spark.sql(sql_02).createOrReplaceTempView("tmp_02")
    spark.sql(sql_03).createOrReplaceTempView("tmp_03")
    #插入数据
    #Load partition data
    spark.sql(insert_sql)
if __name__ == '__main__':
    main()