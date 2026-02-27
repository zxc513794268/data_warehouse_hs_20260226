#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_data_member_invited_activity_data_df.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : sahm data看板-邀请活动数据
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : junpeng.quan
# Create Date           : 2024-04-10
# Data Source           :
# Log                   :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    spark = SparkSession.builder.appName(
        "ads_sa_data_member_invited_activity_data_df").enableHiveSupport().getOrCreate()

    execution_date = str(sys.argv[1])

    # 邀请关系数据
    tmp_member_inviration = f"""
    SELECT  member_id -- 受邀人 
           ,inviter_member_id -- 邀请人 
           ,inviter_code -- 邀请码 
           ,source_type -- 1.链接邀请码;2.手填邀请码;3.顺延邀请关系 
           ,invited_node -- 受邀节点:1.注册;2.开户;3.转入资产 
           ,date_format(created_time, 'yyyy-MM-dd') as invited_date
    FROM sahm_dwd.dwd_sa_mkt_member_invitation_df
    WHERE deleted = 0 -- 有效数据;
    """

    # 汇率
    tmp_exchage_rate = f"""
    SELECT  balance_log_date
           ,origin_currency
           ,rate
    FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
    WHERE balance_log_date <= '{execution_date}'
    AND data_status = 1 -- 有效数据 
    AND exchange_rate_type = 2 -- 账面汇率 
    AND calculate_method = 0 -- 乘法 
    AND dest_currency = 'SAR';
    """

    # 受邀用户满足入金达标的最早时间
    tmp_depost_stand_data = f"""
    SELECT  member_id
           ,MIN(init_date) AS init_date -- 最早满足达标条件的日期 
           ,inviter_member_id
           ,source_type
           ,inviter_code
    FROM
    (
        SELECT  a.init_date
               ,a.member_id
               ,b.inviter_member_id
               ,b.source_type
               ,b.inviter_code
               ,SUM(a.asset_in_balance) over(PARTITION BY a.member_id ORDER BY  a.init_date) AS total_asset_in_balance
        FROM
        (
            SELECT  date_format(aj.occur_time,'yyyy-MM-dd')      AS init_date
                   ,aj.member_id
                   ,SUM(aj.actual_balance * coalesce(er.rate,1)) AS asset_in_balance
            FROM sahm_dws.dws_sas_trd_client_asset_jour_inf_di aj
            LEFT JOIN tmp_exchage_rate er
            ON date_format(aj.occur_time, 'yyyy-MM-dd') = er.balance_log_date AND aj.money_type = er.origin_currency
            WHERE aj.ds = '{execution_date}'
            AND aj.business_type IN (1, 3)
            GROUP BY  date_format(aj.occur_time,'yyyy-MM-dd')
                     ,aj.member_id
        ) a
        INNER JOIN
        (
            SELECT  member_id
                   ,MAX_by(inviter_member_id,invited_node) AS inviter_member_id -- 最近的邀请人
                   ,MAX_by(source_type,invited_node)       AS source_type -- 最近的邀请来源 
                   ,MAX_by(inviter_code,invited_node)      AS inviter_code -- 最近的邀请码 
                   ,MAX(invited_date)                      AS init_date
            FROM tmp_member_inviration
            GROUP BY  member_id
        ) b
        ON a.member_id = b.member_id AND a.init_date >= b.init_date
    )
    WHERE total_asset_in_balance >= 4900 -- 达标条件为超过4900SAR 
    GROUP BY  member_id
           ,inviter_member_id
           ,source_type
           ,inviter_code;
    """

    # 在受邀关系数据中补充后续开户,入金的用户数据,方便计算累计数据
    tmp_union_data = f"""
    SELECT  tmi.init_date
           ,tmi.member_id
           ,tmi.inviter_member_id
           ,tmi.source_type
           ,tmi.invited_node
           ,tmi.inviter_code
           ,tmi.source
    FROM
    ( -- 已存在的邀请关系
        SELECT  invited_date AS init_date
               ,member_id
               ,inviter_member_id
               ,source_type
               ,invited_node
               ,inviter_code
               ,1            AS source -- 数据来源,用来判断数据是源表数据还是补充数据
        FROM tmp_member_inviration
    ) tmi
    UNION ALL
    -- 注册邀请补充后续开户,入金的用户数据;开户邀请的补充后续入金的用户数据
    SELECT  f.init_date
           ,f.member_id
           ,coalesce(tmi3.inviter_member_id,tmi2.inviter_member_id) AS inviter_member_id
           ,coalesce(tmi3.source_type,tmi2.source_type)             AS source_type
           ,f.invited_node
           ,coalesce(tmi3.inviter_code,tmi2.inviter_code)           AS inviter_code
           ,0                                                       AS source
    FROM
    (
        SELECT  open_date AS init_date
               ,member_id
               ,2         AS invited_node -- 开户 
        FROM sahm_dws.dws_sas_pub_user_first_data_df
        WHERE open_date is not null 
        UNION ALL
        SELECT  assets_in_date AS init_date
               ,member_id
               ,3              AS invited_node -- 入金 
        FROM sahm_dws.dws_sas_pub_user_first_data_df
        WHERE assets_in_date is not null 
    ) f
    LEFT JOIN tmp_member_inviration tmi1
    ON f.member_id = tmi1.member_id AND f.invited_node = tmi1.invited_node
    LEFT JOIN tmp_member_inviration tmi2
    ON f.member_id = tmi2.member_id AND tmi2.invited_node = 1
    LEFT JOIN tmp_member_inviration tmi3
    ON f.member_id = tmi3.member_id AND tmi3.invited_node = 2 AND f.invited_node = 3
    WHERE tmi1.member_id is null
    AND (tmi2.member_id is not null or tmi3.member_id is not null)
    UNION ALL -- 补充入金达标记录
    SELECT  init_date
           ,member_id
           ,inviter_member_id
           ,source_type
           ,4 AS invited_node -- 邀请达标 
           ,inviter_code
           ,0 AS source
    FROM tmp_depost_stand_data; 
    """

    insert_sql = f"""
    INSERT OVERWRITE TABLE sahm_ads.ads_sa_data_member_invited_activity_data_df
    SELECT  a.init_date
           ,a.member_id
           ,a.inviter_member_id
           ,a.source_type
           ,a.invited_node
           ,a.inviter_code
           ,a.source
           ,mi.invited_date                                     AS invited_reg_date
           ,'system'                                            AS created_by
           ,'system'                                            AS updated_by
           ,current_timestamp()                                 AS created_time
           ,current_timestamp()                                 AS updated_time
    FROM
    (
        SELECT  init_date
               ,member_id
               ,inviter_member_id
               ,source_type
               ,invited_node
               ,inviter_code
               ,source
        FROM tmp_union_data
    ) a
    LEFT JOIN tmp_member_inviration mi
    ON a.member_id = mi.member_id AND mi.invited_node = 1 AND a.source = 1;
    """

    spark.sql(tmp_member_inviration).createOrReplaceTempView("tmp_member_inviration")
    spark.sql(tmp_exchage_rate).createOrReplaceTempView("tmp_exchage_rate")
    spark.sql(tmp_depost_stand_data).createOrReplaceTempView("tmp_depost_stand_data")
    spark.sql(tmp_union_data).createOrReplaceTempView("tmp_union_data")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
