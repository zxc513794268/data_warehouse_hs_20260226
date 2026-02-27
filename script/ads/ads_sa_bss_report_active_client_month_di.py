#!/usr/bin/python
# -*- coding: utf-8 -*-
#**************************************************************************************************
# Program Name          : ads_sa_bss_report_active_client_month_di.py
# Program Version       : V1.00
# Function Description  : ads_report_script
# Business Description  : sahm 项目
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2023-06-19
# Data Source           : dws_sas_pty_account_base_info_di,dws_sas_trd_client_fund_jour_di,dws_sas_trd_client_stock_jour_di,dws_sas_ast_client_fund_inf_di
#                       dws_sas_ast_client_stock_inf_di,dwd_sas_pub_report_include_biz_code_df,dim_sa_pub_trade_date_df
# LOG                   :
# **************************************************************************************************


from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime


def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_active_client_month_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    start_date = str(sys.argv[1])
    start_month = str(sys.argv[1])[0:7]
    #start_date = '2023-01-05'
    t_target = 'ads_sa_bss_report_active_client_month_di'

    #用户信息
    dws_sas_pty_account_base_info_di = 'dws_sas_pty_account_base_info_di'
    #资金流水表
    dws_sas_trd_client_fund_jour_di = 'dws_sas_trd_client_fund_jour_di'
    #证券变动表
    dws_sas_trd_client_stock_jour_di = 'dws_sas_trd_client_stock_jour_di'
    #客户资金表
    dws_sas_ast_client_fund_inf_di = 'dws_sas_ast_client_fund_inf_di'
    #客户持仓表
    dws_sas_ast_client_stock_inf_di = 'dws_sas_ast_client_stock_inf_di'
    #报表配置
    dwd_sas_pub_report_include_biz_code_df = 'dwd_sas_pub_report_include_biz_code_df'

    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'
    #月第一个营业日
    min_trade_date = spark.sql(f"""select  min(trade_date) as min_trade_date
    from {dim}.{dim_sa_pub_trade_date_df}
    where substr(trade_date,1,7)='{start_month}' and (us_trade_status<>0 or sa_trade_status <>0)
     """).select("min_trade_date").rdd.max()[0]
    #月当前/最后一个营业日
    max_trade_date = spark.sql(f"""select  max(trade_date) as max_trade_date
    from {dim}.{dim_sa_pub_trade_date_df}
    where trade_date <='{start_date}'
    and (us_trade_status<>0 or sa_trade_status <>0) """).select("max_trade_date").rdd.max()[0]
    #账户类型account_type
    accountType = {1:'C',2:'M',3:'Comp',4:'H'}

####===================================================================SQL==========================================================================================####
    #主表：状态正常所有客户数据
    t_client_account_info = f"""
     SELECT  account_owner_id
         ,fund_account
         ,max(chinese_name)  as chinese_name
         ,max(english_name)  as english_name
         ,max(owner_status)  as owner_status  -- 账户状态
         ,max(org_flag)      as org_flag    -- 客户类型
         ,max(money_account_category) as money_account_category  -- 账户类型
     FROM {dws}.{dws_sas_pty_account_base_info_di}
     WHERE ds = '{start_date}'
     and owner_status = 1    -- 1:账户状态正常
     group by account_owner_id,fund_account
    """

    #获取用户活跃数据
    ads_sa_bss_report_active_client_summary_di_01 = f"""
    SELECT  '{start_date}'                                          AS init_date
        ,date_format('{start_date}',"yyyyMM")                       AS report_month
        ,t_account_base.account_owner_id
        ,t_account_base.money_account_category                      AS account_type
        ,MAX(t_account_base.client_name)                            AS client_name
        ,MAX(t_account_base.english_name)                           AS english_name
        ,MIN(t_account_base.fund_account) fund_account
        ,MAX(nvl(t_fund_inf.with_balance,0))                        AS with_balance
        ,MAX(nvl(t_stock_inf.with_stock_on_hand,0))                 AS with_stock_on_hand
        ,MAX(nvl(t_fund_jour.with_cash_movement,0))                 AS with_cash_movement
        ,MAX(nvl(t_stock_jour.with_stock_movement,0))               AS with_stock_movement
    FROM
    (/* 主表包含所有客户以及资金账号 */
        SELECT  account_owner_id
            ,fund_account
            ,chinese_name   AS client_name
            ,english_name
            ,owner_status   -- 账户状态
            ,org_flag       -- 客户类型
            ,CASE
                WHEN org_flag = 3 THEN '{accountType[4]}'
                WHEN money_account_category=1 THEN '{accountType[1]}'
                WHEN money_account_category=2 THEN '{accountType[2]}'
                WHEN money_account_category=3 THEN '{accountType[3]}'
                ELSE money_account_category  END AS money_account_category -- 账户类型
        FROM t_client_account_info
    ) t_account_base
    LEFT JOIN
    (/* 有钱的活跃客户 */
        SELECT  account_owner_id
            ,fund_account
            ,1 AS with_balance
        FROM {dws}.{dws_sas_ast_client_fund_inf_di}
        WHERE substr(ds, 0, 7) = '{start_month}'
        AND current_balance <> 0 -- 当前余额≠0
        GROUP BY  account_owner_id
                ,fund_account
    ) t_fund_inf
    ON t_account_base.account_owner_id = t_fund_inf.account_owner_id AND t_account_base.fund_account = t_fund_inf.fund_account
    LEFT JOIN
    (/* 有券的活跃客户 */
        SELECT  account_owner_id
            ,stock_account as fund_account
            ,1 AS with_stock_on_hand
        FROM {dws}.{dws_sas_ast_client_stock_inf_di}
        WHERE substr(ds, 0, 7) = '{start_month}'
        AND current_quantity <> 0 -- 持仓股票的当前数量≠0
        GROUP BY  account_owner_id
                ,stock_account
    ) t_stock_inf
    ON t_account_base.account_owner_id = t_stock_inf.account_owner_id AND t_account_base.fund_account = t_stock_inf.fund_account
    LEFT JOIN
    (/* 存在一条以(包含一条)资金流水的活跃客户 */
        SELECT  a.account_owner_id
            ,a.fund_account
            ,1 AS with_cash_movement
        FROM {dws}.{dws_sas_trd_client_fund_jour_di} a
        INNER JOIN
        (
            SELECT  biz_code
            FROM {dwd}.{dwd_sas_pub_report_include_biz_code_df}
            WHERE report_no = 14
            AND status = 1
            AND biz_code_type = 2
            AND biz_data_type = 2
        ) b
        ON a.transfer_biz_type = b.biz_code
        WHERE substr(a.ds, 0, 7) = '{start_month}'
        GROUP BY  a.account_owner_id
                ,a.fund_account
    ) t_fund_jour
    ON t_account_base.account_owner_id = t_fund_jour.account_owner_id AND t_account_base.fund_account = t_fund_jour.fund_account
    LEFT JOIN
    (/* 存在一条以(包含一条)证券流水的活跃客户 */
        SELECT  a.account_owner_id
            ,a.fund_account
            ,1 AS with_stock_movement
        FROM {dws}.{dws_sas_trd_client_stock_jour_di} a
        INNER JOIN
        (
            SELECT  biz_code
            FROM {dwd}.{dwd_sas_pub_report_include_biz_code_df}
            WHERE report_no = 28
            AND status = 1
            AND biz_code_type = 2
            AND biz_data_type = 2
        ) b
        ON a.transfer_biz_type = b.biz_code
        WHERE substr(a.ds, 0, 7) = '{start_month}'
        GROUP BY  a.account_owner_id
                ,a.fund_account
    ) t_stock_jour
    ON t_account_base.account_owner_id = t_stock_jour.account_owner_id AND t_account_base.fund_account = t_stock_jour.fund_account
    GROUP BY  t_account_base.account_owner_id,t_account_base.money_account_category
    """

    insert_sql = f"""
    INSERT OVERWRITE TABLE {ads}.{t_target} partition(ds)
    SELECT  a.init_date
           ,a.report_month
           ,'{min_trade_date}'                                                                 AS begin_date
           ,'{max_trade_date}'                                                                 AS end_date
           ,concat(a.account_owner_id,'-',a.fund_account)                                      AS client_ac
           ,a.account_owner_id
           ,a.fund_account
           ,a.client_name
           ,a.english_name
           ,b.money_account_category
           ,b.org_flag
           ,a.account_type
           ,if(a.with_balance = 1,'Y','N')                                                     AS with_balance
           ,if(a.with_stock_on_hand = 1,'Y','N')                                               AS with_stock_on_hand
           ,if(a.with_cash_movement = 1,'Y','N')                                               AS with_cash_movement
           ,if(a.with_stock_movement = 1,'Y','N')                                              AS with_stock_movement
           ,SUM(if(a.account_type = '{accountType[1]}',1,0)) over(partition by a.report_month) AS cash_account_count
           ,SUM(if(a.account_type = '{accountType[2]}',1,0)) over(partition by a.report_month) AS margin_account_count
           ,SUM(if(a.account_type = '{accountType[3]}',1,0)) over(partition by a.report_month) AS comprehensive_account_count
           ,SUM(if(a.account_type = '{accountType[4]}',1,0)) over(partition by a.report_month) AS house_account_count
           ,COUNT(1) over(partition by a.report_month)                                         AS total_account_count
           ,'system'                                                                           AS created_by
           ,'system'                                                                           AS updated_by
           ,now()                                                                              AS created_time
           ,now()                                                                              AS updated_time
           ,'{start_month}'                                                                    AS ds
    FROM ads_sa_bss_report_active_client_summary_di_01 a
    LEFT JOIN t_client_account_info b
    on a.account_owner_id = b.account_owner_id and  a.fund_account = b.fund_account
    WHERE a.account_type in ('{accountType[1]}','{accountType[2]}','{accountType[3]}','{accountType[4]}')
    and (a.with_balance + a.with_stock_on_hand + a.with_cash_movement + a.with_stock_movement) > 0
    """
####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    #创建临时表
    spark.sql(t_client_account_info).createOrReplaceTempView("t_client_account_info")
    spark.sql(ads_sa_bss_report_active_client_summary_di_01).createOrReplaceTempView("ads_sa_bss_report_active_client_summary_di_01")
    #插入数据
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
