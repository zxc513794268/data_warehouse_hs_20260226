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
# Data Source           : dws_sas_pty_user_info_df,dwd_sas_pty_member_df,dwd_sas_trd_member_oper_log_di,dws_sas_pub_user_first_data_df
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
    execution_date = sys.argv[1]
    dws = "sahm_dws"
    dim = "sahm_dim"
    ads = "sahm_ads"
    dwd = "sahm_dwd"
    w_target_table = "ads_sa_data_client_acquisition_conversion_week_wi"
    m_target_table = "ads_sa_data_client_acquisition_conversion_month_mi"
    dws_sas_pty_user_info_df = "dws_sas_pty_user_info_df"
    dwd_sas_pty_member_df = "dwd_sas_pty_member_df"
    dwd_sas_trd_member_oper_log_di = "dwd_sas_trd_member_oper_log_di"
    dws_sas_pub_user_first_data_df = "dws_sas_pub_user_first_data_df"

    # Query variable

    dates = get_date_range(spark, execution_date)
    wfrom = dates[0]
    wto = dates[1]
    mfrom = dates[2]
    mto = dates[3]

    ####=========================================================================SQL====================================================================================================####

    def make_sql(target_table, dfrom, dto):
        """
        根据日期范围生成对应的跑数sql
        :param target_table:
        :param dfrom: 起始日期
        :param dto: 截至日期
        :return: sql
        """

        insert_sql = f"""
        INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION(ds = '{dfrom}')
        SELECT  '{dfrom}'                                                    AS start_date
               ,'{dto}'                                                      AS end_date
               ,parent_id1_name                                            
               ,parent_id2_name                                            
               ,attribution_channel                                        
               ,COUNT(1)                                                     AS reg_pnum
               ,SUM(if(c.member_id is not null,1,0))                         AS login_pnum
               ,SUM(if(d.open_date BETWEEN '{dfrom}' AND '{dto}',1,0))       AS open_success_pnum
               ,SUM(if(d.assets_in_date BETWEEN '{dfrom}' AND '{dto}',1,0))  AS first_asset_pnum
               ,SUM(if(d.trade_date BETWEEN '{dfrom}' AND '{dto}',1,0))      AS first_trade_pnum
               ,current_timestamp()
               ,current_timestamp()
        FROM
        (
            SELECT  member_id
                   ,parent_id1_name
                   ,parent_id2_name
                   ,attribution_channel
            FROM {dws}.{dws_sas_pty_user_info_df}
        ) a
        INNER JOIN
        ( -- app注册用户
            SELECT  member_id
            FROM {dwd}.{dwd_sas_pty_member_df}
            WHERE substr(created_date, 1, 10) BETWEEN '{dfrom}' AND '{dto}'
            AND sell_client IN (1, 2)
        ) b
        ON a.member_id = b.member_id
        LEFT JOIN
        ( -- app登陆用户
            SELECT  member_id
            FROM {dwd}.{dwd_sas_trd_member_oper_log_di}
            WHERE ds BETWEEN '{dfrom}' AND '{dto}'
            AND oper_type IN (0, 1, 38)
            AND sell_client IN (1, 2)
            GROUP BY  member_id
        ) c
        ON a.member_id = c.member_id
        LEFT JOIN
        (
            SELECT  member_id
                   ,open_date
                   ,assets_in_date
                   ,trade_date
            FROM {dws}.{dws_sas_pub_user_first_data_df}
        ) d
        ON b.member_id = d.member_id
        GROUP BY  parent_id1_name
                 ,parent_id2_name
                 ,attribution_channel;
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
