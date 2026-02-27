#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_data_client_acquisition_conversion_data_di.py
# Program Version       : V1.00
# Function Description  : ads层开发脚本
# Business Description  : 沙特-获客关键转化数据
# Parameter Description :
# Execution Frequency   ：day
# Author                : junpeng.quan
# Create Date           : 2023/5/12
# Data Source           : 
# Log                   :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def get_date_range(spark, date):
    """
    获取对应日期的周,月起始截至日期
    :param spark: spark session
    :param date: 数据日期
    :return:
        wfrom: 周起始日
        wto: 周截止日
        mfrom: 月起始日
        mto: 月截止日
    """
    trade_date_df = spark.sql(f"""
       SELECT  week_st_date
              ,week_ed_date
              ,month_st_date
              ,month_ed_date
       FROM sahm_dim.dim_sa_pub_trade_date_df
       WHERE trade_date = '{date}';
    """)
    wfrom = trade_date_df.first().week_st_date
    wto = trade_date_df.first().week_ed_date
    mfrom = trade_date_df.first().month_st_date
    mto = trade_date_df.first().month_ed_date
    return wfrom, wto, mfrom, mto


def main():
    ####===================================================================Environment=======================================================================================####

    spark = SparkSession.builder.appName(
        "ads_data_client_acquisition_conversion_data_di").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter ===================================================================================================####

    # User-defined  variable
    last_date = sys.argv[1]
    dws = "sahm_dws"
    dim = "sahm_dim"
    ads = "sahm_ads"
    dwd = "sahm_dwd"
    w_target_table = "ads_sa_data_kh_conversion_week_wi"
    m_target_table = "ads_sa_data_kh_conversion_month_mi"
    dwd_sas_trd_sensor_appstart_data_df = 'dwd_sas_trd_sensor_appstart_data_df'
    dwd_sas_pty_member_df = "dwd_sas_pty_member_df"
    dwd_sas_trd_member_oper_log_di = "dwd_sas_trd_member_oper_log_di"
    dws_sas_pub_user_first_data_df = "dws_sas_pub_user_first_data_df"
    dwd_sas_acc_account_apply_log_di = "dwd_sas_acc_account_apply_log_di"
    dwd_sas_agt_account_apply_df = "dwd_sas_agt_account_apply_df"
    dwd_sas_agt_member_money_deposit_df = "dwd_sas_agt_member_money_deposit_df"

    # Query variable

    dates = get_date_range(spark, last_date)
    wfrom = dates[0]
    wto = dates[1]
    mfrom = dates[2]
    mto = dates[3]


    # Count the number of registered users who have not activated their accounts on the app.
    tmp_app_register_login_not_open_account = f'''
        select 
            count(distinct distinct_id)
        from {dwd}.{dwd_sas_trd_sensor_appstart_data_df}
        where is_login = 1
        and is_first_day = 1
        and is_open_account = 0
        and ds = '{last_date}'
    '''

    # Count the number of users who have visited the open account homepage.
    tmp_app_open_account_page_view = f'''
        select
            count(distinct distinct_id)
        from {dwd}.{dwd_sas_trd_sensor_appstart_data_df}
        where is_login = 1
        and is_first_day = 1
        and event = 'sa_accountopen_page_view'
        and is_open_account = 0
        and ds = '{last_date}'
    '''

    # Count the number of users who have entered the open account process.
    tmp_app_enter_open_account_process = f'''
        select
            count(distinct distinct_id)
        from {dwd}.{dwd_sas_trd_sensor_appstart_data_df}
        where is_login = 1
        and is_first_day = 1
        and event in ('sa_accountopeningagreement_page_view','sa_marginaccount_page_view','sa_idcard_page_click','sa_basicinformation_page_view','sa_contact_information-page_view','sa_working_page_view','sa_financial_page_view','sa_investmentexperience1_page_view','sa_investmentexperience2_page_view','sa_bankcard_page_view','sa_personalstatement_page_view','sa_signing_page_view')
        and is_open_account = 0
        and ds = '{last_date}'
    '''

    # Count the number of users who have submitted the open account.
    tmp_app_submit_open_account = f'''
        select
            count(distinct a.member_id) as sumbit_open_account_num
        from(
            select
                t2.member_id,
                MAX(if(t1.code = 1900,1,0)) as open_submit_status
            from
            (
                select
                    apply_id,
                    code
                from {dwd}.{dwd_sas_acc_account_apply_log_di}
                where ds = '{last_date}'
            ) t1
            inner join
            (
                select
                    id,
                    member_id
                from {dwd}.{dwd_sas_agt_account_apply_df}
            ) t2
            on t1.apply_id = t2.id
            group by t2.member_id
        ) a
        where a.open_submit_status = 1
    '''



    ####=========================================================================SQL====================================================================================================####

    def make_sql(target_table, dfrom, dto):
        insert_sql = f"""
        INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION(ds = '{dfrom}')
        SELECT  '{dfrom}'                                AS start_date
               ,'{dto}'                                  AS end_date
               ,COUNT(1)                                 AS login_pnum          -- APP注册或登录且未开户用户数
               ,SUM(if(b.member_id is not null,1,0))     AS open_homepage_pnum  -- 开户首页浏览用户数
               ,SUM(if(b.open_temporary_status = 1,1,0)) AS open_temporary_pnum -- 进入开户流程用户数
               ,SUM(if(d.member_id is not null,1,0))     AS charge_apply_pnum   -- 入金发起用户数
               ,SUM(if(b.open_submit_status = 1, 1, 0))  AS open_submit_pnum    -- 提交开户用户数
               ,SUM(if(c.member_id is not null,1,0))     AS open_success_pnum   -- 开户审核通过用户数
               ,current_timestamp()
               ,current_timestamp()
        FROM
        ( -- app注册用户
            SELECT  member_id
            FROM {dwd}.{dwd_sas_pty_member_df}
            WHERE reg_date BETWEEN '{dfrom}' AND '{dto}'
            AND sell_client IN (1, 2)
            UNION
            -- app登陆未开户用户
            SELECT  t1.member_id
            FROM
            (
                SELECT  member_id
                FROM {dwd}.{dwd_sas_trd_member_oper_log_di}
                WHERE ds BETWEEN '{dfrom}' AND '{dto}'
                AND oper_type IN (0, 1, 38)
                AND sell_client IN (1, 2)
                GROUP BY  member_id
            ) t1
            LEFT JOIN
            (
                SELECT  member_id
                FROM {dws}.{dws_sas_pub_user_first_data_df}
                WHERE open_date < '{dfrom}' 
            ) t2
            ON t1.member_id = t2.member_id
            WHERE t2.member_id is null 
        ) a
        LEFT JOIN
        ( -- 开户流程中的数据
            SELECT  t2.member_id
                   ,MAX(if(t1.code > 1001 AND t1.code < 1900,1,0)) AS open_temporary_status
                   ,MAX(if(t1.code = 1900,1,0))                    AS open_submit_status
            FROM
            (
                SELECT  apply_id
                       ,code
                FROM {dwd}.{dwd_sas_acc_account_apply_log_di}
                WHERE ds BETWEEN '{dfrom}' AND '{dto}' 
            ) t1
            INNER JOIN
            (
                SELECT  id
                       ,member_id
                FROM {dwd}.{dwd_sas_agt_account_apply_df}
            ) t2
            ON t1.apply_id = t2.id
            GROUP BY  t2.member_id
        ) b
        ON a.member_id = b.member_id
        LEFT JOIN
        ( -- 开户成功用户
            SELECT  member_id
            FROM {dws}.{dws_sas_pub_user_first_data_df}
            WHERE open_date BETWEEN '{dfrom}' AND '{dto}' 
        ) c
        ON b.member_id = c.member_id
        LEFT JOIN`
        ( -- 入金发起用户
            SELECT  member_id
            FROM {dwd}.{dwd_sas_agt_member_money_deposit_df}
            WHERE substr(created_date, 1, 10) BETWEEN '{dfrom}' AND '{dto}'
            GROUP BY  member_id
        ) d
        ON b.member_id = d.member_id;
        """

        return insert_sql

    ####==========================================================================Code======================================================================================================####

    # Create temporary view

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    if execution_date == wto:
        insert_sql = make_sql(w_target_table, wfrom, wto)
        spark.sql(insert_sql)
        print("周数据完成!")
    if execution_date == mto:
        insert_sql = make_sql(m_target_table, mfrom, mto)
        spark.sql(insert_sql)
        print("月数据完成!")


if __name__ == '__main__':
    main()
