#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_email_open_account_list_df.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : 
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2024-02-01
# Data Source           :
# Log                   :
# **************************************************************************************************


from pyspark.sql import SparkSession
import sys


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_email_open_account_list_df").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter =====================================================================================####

    # defined variable
    execution_date = str(sys.argv[1])

    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    ads_sa_email_open_account_list_df = 'ads_sa_email_open_account_list_df'
    dwd_sas_pty_customer_base_info_df = 'dwd_sas_pty_customer_base_info_df'
    dws_sas_pub_user_first_data_df = 'dws_sas_pub_user_first_data_df'
    dwd_sas_pty_customer_identity_info_df = 'dwd_sas_pty_customer_identity_info_df'
    dwd_sas_acc_customer_asset_account_df = 'dwd_sas_acc_customer_asset_account_df'
    dws_sas_pty_account_base_info_di = 'dws_sas_pty_account_base_info_di'
    dwd_sa_pty_customer_financial_profile_di = 'dwd_sa_pty_customer_financial_profile_di'
    dwd_sas_agt_account_apply_df = 'dwd_sas_agt_account_apply_df'
    dwd_sas_pty_account_owner_di = 'dwd_sas_pty_account_owner_di'

    ####================================================================================================================

    insert_sql = f"""
    INSERT OVERWRITE TABLE {ads}.{ads_sa_email_open_account_list_df}
    SELECT  distinct oa.hs_no                                                                     AS sahm_id
           ,sahm_decrypt_platform(ob.id_no)                                                       AS id
           ,CASE WHEN ob.id_kind = 100 THEN 'ID'
                 WHEN ob.id_kind = 103 THEN 'iqama' END                                           AS id_type
           ,date_format(ob.id_no_end_date,'yyyy-MM-dd')                                           AS id_expiry_date
           ,oc.third_account                                                                      AS csd_account_number
           ,oa.name                                                                               AS name_arabic
           ,oa.english_name                                                                       AS eng_name
           ,CASE WHEN oh.account_owner_status = 1 THEN 'NORMAL'  WHEN oh.account_owner_status = 2 THEN 'SUSPEND'
                 WHEN oh.account_owner_status = 3 THEN 'LOST'
                 WHEN oh.account_owner_status = 4 THEN 'CANCEL'
                 WHEN oh.account_owner_status = 5 THEN 'DORMANT'
                 WHEN oh.account_owner_status = 6 THEN 'TRANSFERING_IN'
                 WHEN oh.account_owner_status = 7 THEN 'TRANSFERING_OUT'
                 WHEN oh.account_owner_status = 8 THEN 'TRANSFER_FINISH'
                 WHEN oh.account_owner_status = 9 THEN 'TRANSFER_DOWN_FINISH' END                 AS account_status
           ,date_format(oa.opened_time,'yyyy-MM-dd')                                              AS account_opening_data
           ,oa.birth_date                                                                         AS date_of_birth
           ,CASE WHEN oa.customer_type = 1 THEN 'Natural Person'
                 WHEN oa.customer_type = 2 THEN 'Institution' END                                 AS investor_type
           ,oa.nationality_code                                                                   AS nationality
           ,CASE WHEN oa.gender = 1 THEN 'Male'
                 WHEN oa.gender = 2 THEN 'Female'  ELSE 'Other' END                               AS gender
           ,CASE WHEN og.cra_edd_init_level = 0 THEN 'Low'
                 WHEN og.cra_edd_init_level = 1 THEN 'Medium'
                 WHEN og.cra_edd_init_level = 2 THEN 'High'  ELSE og.cra_edd_init_level END       AS init_risk
           ,CASE WHEN og.cra_edd_finally_level = 0 THEN 'Low'
                 WHEN og.cra_edd_finally_level = 1 THEN 'Medium'
                 WHEN og.cra_edd_finally_level = 2 THEN 'High'  ELSE og.cra_edd_finally_level END AS finally_risk
           ,concat_ws(',',transform(split(source_of_income,','),x-> CASE WHEN x = 1 THEN 'Salary' WHEN x = 2 THEN 'Business Income' WHEN x = 3 THEN 'Dividend3-Dividend' WHEN x = 4 THEN 'House Rent' WHEN x = 5 THEN 'Real estate' WHEN x = 6 THEN 'Stocks' WHEN x = 99 THEN 'Other Income' end)) AS source_of_income
           ,CASE WHEN oa.source = 0 THEN 'Opened electronically'
                 WHEN oa.source = 1 THEN 'Opened offline'  ELSE oa.source                      END AS opened_electronically_and_offline
           ,'system'                                                                               AS created_by
           ,'system'                                                                               AS updated_by
           ,current_timestamp()                                                                    AS created_time
           ,current_timestamp()                                                                    AS updated_time
    FROM {dwd}.{dwd_sas_pty_customer_base_info_df} oa
    INNER JOIN {dws}.{dws_sas_pub_user_first_data_df} oaa
    ON oa.member_id = oaa.member_id AND oaa.open_date <= '{execution_date}'
    INNER JOIN {dwd}.{dwd_sas_pty_customer_identity_info_df} ob
    ON oa.member_id = ob.member_id AND ob.related_type = 2 AND ob.status = 1
    LEFT JOIN
    (
        SELECT  member_id
               ,third_account
        FROM {dwd}.{dwd_sas_acc_customer_asset_account_df}
        WHERE (third_account <> '' AND third_account is not null AND third_account <> 'NULL' AND third_account <> '' AND third_account <> ' ')
        AND status = 1 
    )oc
    ON oa.member_id = oc.member_id
    LEFT JOIN
    (
        SELECT  distinct client_id
               ,account_owner_id
               ,owner_status
        FROM {dws}.{dws_sas_pty_account_base_info_di}
        WHERE ds = '{execution_date}' 
    )od
    ON oaa.client_id = od.client_id
    LEFT JOIN
    (
        SELECT  member_id
               ,MAX(approximate_annual_income) AS approximate_annual_income
               ,MAX(approximate_net_worth)     AS approximate_net_worth
               ,MAX(source_of_income)          AS source_of_income
               ,MAX(income_detail)             AS income_detail
               ,MAX(fund_source_country)       AS fund_source_country
        FROM
        (
            SELECT  member_id
                   ,if(attr_type = 1001,get_json_object(attr_value,'$.value'),null) AS approximate_annual_income
                   ,if(attr_type = 1002,get_json_object(attr_value,'$.value'),null) AS approximate_net_worth
                   ,if(attr_type = 1003,get_json_object(attr_value,'$.value'),null) AS source_of_income
                   ,if(attr_type = 1003,get_json_object(attr_value,'$.other'),null) AS income_detail
                   ,if(attr_type = 1004,get_json_object(attr_value,'$.value'),null) AS fund_source_country
            FROM {dwd}.{dwd_sa_pty_customer_financial_profile_di}
            WHERE ds = '{execution_date}'
            AND status = 1
            AND related_type = 2 
        ) t
        GROUP BY  member_id
    )oe
    ON oa.member_id = oe.member_id
    LEFT JOIN
    (
        SELECT  member_id
               ,hs_no
               ,cra_edd_init_level
               ,cra_edd_finally_level
        FROM {dwd}.{dwd_sas_agt_account_apply_df}
        WHERE status = 4
        AND (cra_edd_init_level is not null or cra_edd_finally_level is not null) 
    )og
    ON oa.member_id = og.member_id
    LEFT JOIN
    (
        SELECT  id
               ,account_owner_status
        FROM {dwd}.{dwd_sas_pty_account_owner_di}
        WHERE ds = '{execution_date}' 
    )oh
    ON oaa.account_owner_id = oh.id
    WHERE oa.status = 1;
    """

    ####==========================================================================Code===========================================================================================####

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    # spark.sql("select * from tmp_customer_interest_1 where client_id = '10008928'").show()
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
