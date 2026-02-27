#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : dim_sa_pub_merchant_channel_di.py
# Program Version       : V1.00
# Function Description  : dim_script
# Business Description  : 商户信息表/每日全量快照(商户付费模式可能会更新)
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : byron.wu
# Create Date           : 2024-10-22
# Data Source           :
# Log                   :
#**************************************************************************************************
from pyspark.sql import SparkSession
import sys


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dim_sa_pub_merchant_channel_di").enableHiveSupport().getOrCreate()


    ####====================================================================== Parameter ===================================================================================================####

    start_date = str(sys.argv[1])
    end_date = str(sys.argv[2]) if len(sys.argv) > 2 else start_date
    target_table = 'sahm_dim.dim_sa_pub_merchant_channel_di'
    ods_ksa_cps_merchant_df = 'sahm_ods.ods_ksa_cps_merchant_df'
    ods_ksa_channel_market_channel_ext_df = 'sahm_ods.ods_ksa_channel_market_channel_ext_df'
    ods_ksa_cps_merchant_channel_df = 'sahm_ods.ods_ksa_cps_merchant_channel_df'
    ods_sas_dict_code_value_df = 'sahm_ods.ods_sas_dict_code_value_df'

    insert_dim_sa_pub_merchant_channel_di = f"""
    insert overwrite table {target_table}
    SELECT  t.id                                                                                         AS merchant_id
           ,t.name                                                                                       AS merchant_name
           ,default.sahm_decrypt_platform(t.phone)                                                       AS merchant_phone -- 解密
           ,default.sahm_decrypt_platform(t.email)                                                       AS merchant_email -- 解密
           ,t.settlement_type                                                                            AS settlement_type_init
           ,case t.settlement_type 
                when 0 then 'UNKNOWN'
                when 1 then 'SYSTEM'
                when 2 then 'NON_SYSTEM'
                else t.settlement_type end                                                               AS settlement_type
           ,t.paid_category                                                                              AS paid_category_init
           ,coalesce(pcc.value,'UNKNOWN')                                                                AS  paid_category
           ,t.paid_mode                                                                                  AS paid_mode_init
           ,coalesce(pmc.value,'UNKNOWN')                                                                AS paid_mode
           ,t.kol_inviter_id                                                                             AS kol_inviter_id
           ,""                                                                                           AS mcn             -- 上游未开发完 
           ,t.account_manager                                                                            AS account_manager
           ,CASE WHEN t2.recalc_type = 1 THEN '是'  ELSE '否' END                                         AS recalc_type
           ,CASE WHEN t2.media_platform = 0 THEN 'other'  ELSE coalesce(code_value.value,"") END         AS media_platform
           ,case t2.promo_path_type WHEN 1 THEN 'APP' WHEN 2 THEN 'H5' WHEN 3 THEN 'Package' else "" end AS promo_path_type
           ,case t2.promo_goal_type WHEN 1 THEN 'Performance' WHEN 2 THEN 'Branding' else "" end         AS promo_goal_type
           ,t1.channel_id                                                                                AS channel_id
           ,now()                                                                                        AS create_time
           ,now()                                                                                        AS update_time
           ,t.ds
    FROM
    (
        SELECT  ds
            ,id
            ,name
            ,phone
            ,email
            ,settlement_type
            ,paid_category
            ,paid_mode
            ,kol_inviter_id
            ,account_manager
        FROM {ods_ksa_cps_merchant_df}
        WHERE ds >= '{start_date}'
        AND ds <= '{end_date}'
        AND status = 1
        AND deleted = 0 
    ) t
    LEFT JOIN
    (
        SELECT  distinct ds,merchant_id,channel_id
        FROM {ods_ksa_cps_merchant_channel_df}
        WHERE ds >= '{start_date}'
        AND ds <= '{end_date}'
        AND deleted = 0 
    ) t1
    ON t.id = t1.merchant_id AND t.ds = t1.ds
    LEFT JOIN
    (
        SELECT  ds
            ,channel_id
            ,owner
            ,promo_path_type -- 推广路径[1-App, 2-H5, 3-package]
            ,promo_goal_type -- 推广目标[0-无, 1-performance, 2-branding]
            ,media_platform
            ,recalc_type -- 邀请复算[0-不参与, 1-参与]
        FROM {ods_ksa_channel_market_channel_ext_df}
        WHERE ds >= '{start_date}'
        AND ds <= '{end_date}' 
    ) t2
    ON t1.channel_id = t2.channel_id AND t1.ds = t2.ds
    LEFT JOIN
    (
        SELECT  distinct ds
               ,code
               ,value
        FROM {ods_sas_dict_code_value_df}
        WHERE ds >= '{start_date}'
        AND ds <= '{end_date}'
        AND region = 'SAU'
        AND app = 'CHANNEL'
        AND collection = 'MEDIA_PLATFORM'
        AND deleted = 0 
    ) code_value
    ON t2.ds = code_value.ds AND t2.media_platform = code_value.code
    LEFT JOIN
    (
        SELECT  distinct ds
               ,code
               ,value
        FROM {ods_sas_dict_code_value_df}
        WHERE ds >= '{start_date}'
        AND ds <= '{end_date}'
        AND region = 'SAU'
        AND app = 'XSHARE'
        AND collection = 'PAID_MODE'
        AND deleted = 0 
    ) pmc
    ON t.ds = pmc.ds AND t.paid_mode = pmc.code
    LEFT JOIN
    (
        SELECT  distinct ds
               ,code
               ,value
        FROM {ods_sas_dict_code_value_df}
        WHERE ds >= '{start_date}'
        AND ds <= '{end_date}'
        AND region = 'SAU'
        AND app = 'XSHARE'
        AND collection = 'PAID_CATEGORY'
        AND deleted = 0 
    ) pcc
    ON t.ds = pcc.ds AND t.paid_category = pcc.code
    """

    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    # 确保输出的日期字段为yyyy-MM-dd 或 yyyy-MM-dd HH:mm:ss
    spark.sql(insert_dim_sa_pub_merchant_channel_di)


if __name__ == '__main__':
    main()
