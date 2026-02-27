#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# Program Name          : ads_sa_crm_ad_channel_member_data_di.py
# Program Version       : V2.00
# Function Description  : ads_script
# Business Description  : appsflyer channel data
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2023-01-20
# Data Source 			:
# Log                   : v1:2023-01-20/v2:2024-02-25
# v2-(通过比对AFrid的后5位是否 等于 (memberID * 9999)值的前五位，如不相等，需将该条广告数据置为无效，在归因查询数据时，不做处理。)
# **************************************************************************************************

import sys

from pyspark.sql import SparkSession




def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_crm_ad_channel_member_data_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    ads = "sahm_ads"
    dwd = "sahm_dwd"
    execution_date = str(sys.argv[1])
    target_table = 'ads_sa_crm_ad_channel_member_data_di'

    ads_sa_appsflyer_in_app_events_report_di = 'ads_sa_appsflyer_in_app_events_report_di'

####=========================================================================SQL======================================================================================================####

	#app数据历史sql未修改
    sql_ads_sa_appsflyer_in_app_events_report_di = f"""
    with in_app_event as
    (
        SELECT  SUBSTR(get_json_object(event_value,'$.rID'),1,(LENGTH(get_json_object(event_value,'$.rID')) - 5))       AS member_id
               ,NVL(get_json_object(event_value,'$.rID'),"")                                                            AS eventValueRID
               ,NVL(get_json_object(event_value,'$.Market'),"")                                                         AS market
               ,campaign                                                                                                AS ad_campaign
               ,campaign_id                                                                                             AS ad_campaign_id
               ,nvl(media_source,'none')                                                                                AS ad_partner
               ,partner                                                                                                 AS ad_agency
               ,Channel                                                                                                 AS ad_channel_name
               ,CASE
                     WHEN (event_name = 'app_sign_in_new_user') THEN 1
                     when (event_name = 'firstAssetsSuccess') THEN 4
                     ELSE 2 END                                                                                         AS ad_event
               ,event_time                                                                                              AS ad_time
               ,attributed_touch_type                                                                                   AS ad_touch_type
               ,attributed_touch_time                                                                                   AS ad_touch_time
               ,install_time
               ,appsflyer_id
               ,country_code
               ,network_account_id
               ,adset_id
               ,ds
        FROM {ads}.{ads_sa_appsflyer_in_app_events_report_di}
        WHERE ds = '{execution_date}'
        AND event_name IN ("app_sign_in_new_user", "accountOpenVerifySubmit","accSuccess","firstAssetsSuccess") 	-- app_sign_in_new_user(注册成功)、accountOpenVerifySubmit(提交开户审核)、accSuccess(开户成功)、firstAssetsSuccess(入金成功)
        AND nvl(media_source, "null") <> 'test'
        AND platform IN ('ios', 'android')
        AND LENGTH(get_json_object(event_value,'$.rID')) > 5
        AND campaign IS NOT NULL
        AND event_time  IS NOT NULL
    )
    SELECT  2                                                                   AS provider
            ,member_id
            ,case market WHEN 'US' THEN 'P' WHEN 'Saudi' THEN 'SA' else market end   AS market
            ,ad_campaign
            ,ad_campaign_id
            ,ad_partner
            ,ad_agency
            ,ad_channel_name
            ,ad_event
            ,ad_time
            ,ad_touch_type
            ,ad_touch_time
            ,install_time
            ,appsflyer_id
            ,country_code
            ,network_account_id
            ,adset_id
            ,'in_app_events'												        AS source_table
            ,ds
    FROM in_app_event
    where substr(eventValueRID, -5) = substr(cast(cast(substr(eventValueRID, 1, length(eventValueRID) - 5) as bigint) * 9999 as string), 1, 5)
    """

    insert_sql = f"""
        INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION (ds)
        SELECT  provider
                ,ds AS init_date
                ,member_id
                ,market
                ,ad_campaign
                ,ad_campaign_id
                ,ad_partner
                ,ad_agency
                ,ad_channel_name
                ,ad_event
                ,ad_time
                ,ad_touch_type
                ,ad_touch_time
                ,install_time
                ,appsflyer_id
                ,country_code
                ,network_account_id
                ,adset_id
                ,source_table
                ,'system'           AS created_by
                ,'system'           AS updated_by
                ,current_timestamp  AS created_time
                ,current_timestamp  AS updated_time
                ,ds
        FROM  t_app
    """
####========================================================================Code======================================================================================================####
	#Create temporary view
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(sql_ads_sa_appsflyer_in_app_events_report_di).createOrReplaceTempView("t_app")
    #Load  data
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
