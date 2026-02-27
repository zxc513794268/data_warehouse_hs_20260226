#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : dws_sas_trd_member_login_log_di.py
# Program Version       : V1.00
# Function Description  : dws_script
# Business Description  : 用户登录日志表
# Parameter Description : 获取用户每天各操作类型首次行为数据
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2023-06-12
# Data Source           : dws_sas_trd_client_asset_jour_inf_di,dwd_sas_trd_member_oper_log_di,dwd_sas_pty_customer_base_info_df
#,dwd_sas_trd_trade_view_for_app_di,dwd_sas_pty_member_df,dwd_sas_agt_account_apply_df,dwd_sas_agt_member_money_deposit_df
#,dwd_sas_acc_customer_fund_account_df,dim_sa_pub_market_channel_df,dwd_sas_trd_all_security_success_entrust_di,dwd_sas_trd_us_security_success_entrust_di
# Log                   :
#**************************************************************************************************

from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("dws_sas_trd_member_login_log_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    start_date = sys.argv[1]
    dws = "sahm_dws"
    dwd = "sahm_dwd"
    dim = "sahm_dim"
    dws_sas_trd_member_login_log_di = 'dws_sas_trd_member_login_log_di'
    #用户操作日志
    dwd_sas_trd_member_oper_log_di = 'dwd_sas_trd_member_oper_log_di'
    dwd_sas_pty_customer_base_info_df = 'dwd_sas_pty_customer_base_info_df'
    #出入金
    dws_sas_trd_client_asset_jour_inf_di = 'dws_sas_trd_client_asset_jour_inf_di'

    dwd_sas_pty_member_df = 'dwd_sas_pty_member_df'
    dwd_sas_agt_account_apply_df = 'dwd_sas_agt_account_apply_df'
    dwd_sas_agt_member_money_deposit_df = 'dwd_sas_agt_member_money_deposit_df'
    dwd_sas_acc_customer_fund_account_df = 'dwd_sas_acc_customer_fund_account_df'

    dim_sa_pub_market_channel_df = 'dim_sa_pub_market_channel_df'
    dwd_sas_trd_all_security_success_entrust_di = 'dwd_sas_trd_all_security_success_entrust_di'

    dwd_sas_trd_us_security_success_entrust_di = 'dwd_sas_trd_us_security_success_entrust_di'


####=========================================================================SQL==========================================================================================####
    sql_dws_sas_trd_member_login_log_di_01 = f"""
    SELECT  t_log.id
        ,t_log.member_id
        ,t_fund_account.account_owner_id
        ,t_log.oper_type
        ,t_log.created_date
        ,t_log.ip
        ,t_log.ip_info
        ,t_log.flag_bit
        ,t_log.flag_version
        ,t_log.features
        ,t_log.features_version
        ,t_log.sell_client
        ,t_log.sell_channel
    FROM
    (
        SELECT  id
            ,member_id
            ,oper_type
            ,created_date
            ,row_number() over(partition by member_id,oper_type ORDER BY created_date desc nulls last) AS rk
            ,row_number() over(partition by member_id,oper_type ORDER BY created_date asc nulls last) AS rn
            ,ip
            ,ip_info
            ,flag_bit
            ,flag_version
            ,features
            ,features_version
            ,sell_client
            ,sell_channel
        FROM {dwd}.{dwd_sas_trd_member_oper_log_di}
        WHERE ds = '{start_date}'
        and oper_type is not null
    ) t_log
    LEFT JOIN
    (
        SELECT  member_id
            ,MAX(bss_account) AS account_owner_id
        FROM {dwd}.{dwd_sas_acc_customer_fund_account_df}
        GROUP BY  member_id
    ) t_fund_account
    ON t_log.member_id = t_fund_account.member_id
    WHERE t_log.rk = 1 or t_log.rn = 1
    """
    #获取首交易时间：trade_time
    sql_first_trade_time = f"""
    SELECT
        t.account_owner_id
        ,coalesce(least(t_all.trade_time,t_us.trade_time),t_all.trade_time,t_us.trade_time) as trade_time
    from
    (
        select account_owner_id from dws_sas_trd_member_login_log_di_01 group by account_owner_id
    )  t
    left join(
        select
            account_owner_id
            ,min(transact_time) as trade_time
        from {dwd}.{dwd_sas_trd_all_security_success_entrust_di}
        where type in (0,1)  -- 交易单类型：0-正常，1-新单，2-对冲单
        and status = 0  -- 状态-0:正常,-99：删除,7:已被成交纠正,2：成交取消(模拟器),6:已删除或柜台客户端进行成交取消
        and ds<='{start_date}'
        group by account_owner_id
    ) t_all
    on t.account_owner_id = t_all.account_owner_id
    left join
    (
        select
            account_owner_id
            ,min(transact_time) as trade_time
        from {dwd}.{dwd_sas_trd_us_security_success_entrust_di}
        where  status <> -99   -- 状态-0:正常,-99:删除
        and ds<='{start_date}'
        group by account_owner_id
    ) t_us
    on t.account_owner_id = t_us.account_owner_id
    """

    sql_dws_sas_trd_member_login_log_di_02 = f"""
    SELECT
        t_log.id
        ,t_log.member_id
        ,t_member.hs_no
        ,substr(t_log.account_owner_id,2)                                           AS client_id
        ,t_log.account_owner_id                                                     AS account_owner_id
        ,t_log.oper_type                                                            AS oper_type
        ,t_log.created_date                                                         AS created_date
        ,t_log.ip                                                                   AS ip
        ,t_log.ip_info                                                              AS ip_info
        ,t_log.flag_bit                                                             AS flag_bit
        ,t_log.flag_version                                                         AS flag_version
        ,t_log.features                                                             AS features
        ,t_log.features_version                                                     AS features_version
        ,t_log.sell_client                                                          AS sell_client
        ,t_log.sell_channel                                                         AS sell_channel
        ,nvl(t_log_sum.oper_cnt,0)                                                  AS oper_cnt
        ,t_base_info.open_time                                                      AS open_time
        ,if(to_date(t_base_info.open_time) = to_date(t_log.created_date),1,0)       AS open_flag
        ,t_asset_jour.assets_in_time                                                AS charge_time
        ,if(to_date(t_asset_jour.assets_in_time) = to_date(t_log.created_date),1,0) AS charge_flag
        ,date_format(t_first_trade_time.trade_time,'yyyy-MM-dd')                    AS trade_date
        ,date_format(t_first_trade_time.trade_time,'yyyy-MM-dd HH:mm:ss')           AS trade_time
        ,if(to_date(t_first_trade_time.trade_time) = to_date(t_log.created_date),1,0)            AS trade_flag
        ,CASE
            WHEN t_first_trade_time.trade_time is not null then 4
            WHEN t_asset_jour.assets_in_time IS NOT NULL THEN 3
            WHEN t_base_info.open_time IS NOT NULL THEN 2
            ELSE 1 END                                                              AS client_type
        ,t_member.sell_channel                                                      AS reg_channel
        ,t_reg_channel.channel_name                                                 AS reg_channel_name
        ,t_apply.sell_channel                                                       AS open_channel
        ,t_open_channel.channel_name                                                AS open_channel_name
        ,t_deposit.sell_channel                                                     AS deposit_channel
        ,t_deposit_channel.channel_name                                             AS deposit_channel_name
    FROM dws_sas_trd_member_login_log_di_01 t_log
    LEFT JOIN
    (
        SELECT  member_id
            ,oper_type
            ,COUNT(1) AS oper_cnt
        FROM {dwd}.{dwd_sas_trd_member_oper_log_di}
        WHERE ds = '{start_date}'
        GROUP BY  member_id
                ,oper_type
    ) t_log_sum
    ON t_log.member_id = t_log_sum.member_id and t_log.oper_type=t_log_sum.oper_type

    LEFT JOIN
    (
        SELECT  distinct date_format(opened_time,'yyyy-MM-dd HH:mm:ss') AS open_time
            ,member_id
        FROM {dwd}.{dwd_sas_pty_customer_base_info_df}
        WHERE status = 1
        AND to_date(opened_time)<='{start_date}'
    ) t_base_info
    ON t_log.member_id = t_base_info.member_id
    LEFT JOIN
    (
        SELECT  member_id
            ,MIN(occur_time) AS assets_in_time -- 首入资产时间
        FROM {dws}.{dws_sas_trd_client_asset_jour_inf_di}
        WHERE business_type IN (1, 3)  -- 1入金, 3入股
        AND ds = '{start_date}'
        AND trade_date<='{start_date}'
        GROUP BY  member_id
    ) t_asset_jour
    ON t_log.member_id = t_asset_jour.member_id
    left join t_first_trade_time
    on t_log.account_owner_id = t_first_trade_time.account_owner_id
    LEFT JOIN
    (
        SELECT  id AS member_id
            ,hs_no
            ,sell_channel
        FROM {dwd}.{dwd_sas_pty_member_df}
    ) t_member
    ON t_log.member_id = t_member.member_id
    LEFT JOIN
    (
        SELECT  member_id
            ,sell_channel
        FROM {dwd}.{dwd_sas_agt_account_apply_df}
        WHERE sell_channel is not null
        AND opened_time is not null
        AND status <> '0'
        GROUP BY  member_id
                ,sell_channel
    ) t_apply
    ON t_log.member_id = t_apply.member_id
    LEFT JOIN
    (
        SELECT  member_id
            ,sell_channel
            ,row_number() over(partition by member_id ORDER BY end_date asc nulls last) AS rk
        FROM {dwd}.{dwd_sas_agt_member_money_deposit_df}
        WHERE status = 2
        AND sell_channel is not null
    ) t_deposit
    ON t_deposit.member_id = t_log.member_id AND t_deposit.rk = 1
    LEFT JOIN
    (
        SELECT  sell_channel
            ,channel_name
        FROM {dim}.{dim_sa_pub_market_channel_df}
    ) t_reg_channel
    ON t_member.sell_channel = t_reg_channel.sell_channel
    LEFT JOIN
    (
        SELECT  sell_channel
            ,channel_name
        FROM {dim}.{dim_sa_pub_market_channel_df}
    ) t_open_channel
    ON t_apply.sell_channel = t_open_channel.sell_channel
    LEFT JOIN
    (
        SELECT  sell_channel
            ,channel_name
        FROM {dim}.{dim_sa_pub_market_channel_df}
    ) t_deposit_channel
    ON t_deposit.sell_channel = t_deposit_channel.sell_channel
    """

    #data insert
    insert_sql = f"""
    insert overwrite table {dws}.{dws_sas_trd_member_login_log_di} partition(ds='{start_date}')
    SELECT
        '{start_date}' as init_date
        ,id
        ,member_id
        ,hs_no
        ,client_id
        ,account_owner_id
        ,oper_type
        ,created_date
        ,ip
        ,ip_info
        ,flag_bit
        ,flag_version
        ,features
        ,features_version
        ,sell_client
        ,sell_channel
        ,oper_cnt
        ,open_time
        ,open_flag
        ,charge_time
        ,charge_flag
        ,trade_date
        ,trade_time
        ,trade_flag
        ,client_type
        ,reg_channel
        ,reg_channel_name
        ,open_channel
        ,open_channel_name
        ,deposit_channel
        ,deposit_channel_name
        ,current_timestamp() as created_time
        ,current_timestamp() as updated_time
    FROM dws_sas_trd_member_login_log_di_02
    """
####======================================================================Code======================================================================================================####
    #创建临时表
    #Create temporary view
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(sql_dws_sas_trd_member_login_log_di_01).createOrReplaceTempView("dws_sas_trd_member_login_log_di_01")
    spark.sql(sql_first_trade_time).createOrReplaceTempView("t_first_trade_time")
    spark.sql(sql_dws_sas_trd_member_login_log_di_02).createOrReplaceTempView("dws_sas_trd_member_login_log_di_02")
    #插入数据
    #Load partition data
    spark.sql(insert_sql)
if __name__ == '__main__':
    main()