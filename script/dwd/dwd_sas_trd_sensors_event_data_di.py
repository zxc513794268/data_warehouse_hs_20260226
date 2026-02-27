#!/usr/bin/python
# -*- coding: utf-8 -*-
#**************************************************************************************************
# Program Name          : dwd_sas_trd_sensors_event_data_di.py
# Program Version       : V1.00
# Function Description  : dwd_report_script
# Business Description  : sahm 神策事件日志数据
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2023-08-02
# Data Source           :
# LOG                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime

def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("dwd_sas_trd_sensors_event_data_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    execution_date = str(sys.argv[1])
    #start_date = '2023-01-05'
    target_table = 'sahm_dwd.dwd_sas_trd_sensors_event_data_di'
    source_table = "sahm_ods.ods_ksa_sensors_event_data_di"
####===================================================================SQL==========================================================================================####
    insert_sql = f"""
	INSERT OVERWRITE TABLE {target_table}
    SELECT  get_json_object(tmp_json,"$.date")                          AS event_date
           ,get_json_object(tmp_json,"$.event")                         AS event_name
           ,get_json_object(tmp_json,"$.time")                          AS event_time
           ,get_json_object(tmp_json,"$.user_id")                       AS user_id
           ,get_json_object(tmp_json,"$.distinct_id")                   AS distinct_id
           ,get_json_object(tmp_json,"$.device_id")                     AS device_id
           ,get_json_object(tmp_json,"$.app_id")                        AS app_id
           ,nvl(get_json_object(tmp_json,"$.is_login"),0)               AS is_login
           ,get_json_object(tmp_json,"$.receive_time")                  AS receive_time
           ,get_json_object(tmp_json,"$.os")                            AS os
           ,nvl(get_json_object(tmp_json,"$.is_first_time"),0)          AS is_first_time
           ,nvl(get_json_object(tmp_json,"$.wifi"),0)                   AS wifi
           ,get_json_object(tmp_json,"$.network_type")                  AS network_type
           ,get_json_object(tmp_json,"$.idmap_reason")                  AS idmap_reason
           ,get_json_object(tmp_json,"$.platform_type")                 AS platform_type
           ,get_json_object(tmp_json,"$.province")                      AS province
           ,get_json_object(tmp_json,"$.city")                          AS city
           ,get_json_object(tmp_json,"$.model")                         AS model
           ,nvl(get_json_object(tmp_json,"$.screen_width"),0)           AS screen_width
           ,get_json_object(tmp_json,"$.app_version")                   AS app_version
           ,get_json_object(tmp_json,"$.country")                       AS country
           ,get_json_object(tmp_json,"$.market_region")                 AS market_region
           ,nvl(get_json_object(tmp_json,"$.is_open_account"),0)        AS is_open_account
           ,get_json_object(tmp_json,"$.app_name")                      AS app_name
           ,get_json_object(tmp_json,"$.title")                         AS title
           ,nvl(get_json_object(tmp_json,"$.resume_from_background"),0) AS resume_from_background
           ,get_json_object(tmp_json,"$.screen_name")                   AS screen_name
           ,get_json_object(tmp_json,"$.ip")                            AS ip
           ,nvl(get_json_object(tmp_json,"$.screen_height"),0)          AS screen_height
           ,get_json_object(tmp_json,"$.os_version")                    AS os_version
           ,nvl(get_json_object(tmp_json,"$.is_first_day"),0)           AS is_first_day
           ,get_json_object(tmp_json,"$.brand")                         AS brand
           ,get_json_object(tmp_json,"$.lib")                           AS lib
           ,nvl(get_json_object(tmp_json,"$.timezone_offset"),0)        AS timezone_offset
           ,get_json_object(tmp_json,"$.manufacturer")                  AS manufacturer
           ,get_json_object(tmp_json,"$.track_signup_original_id")      AS track_signup_original_id
           ,json                                                        AS event_json
           ,CURRENT_TIMESTAMP                                           AS load_time
           ,'{execution_date}'                                          AS ds
    FROM
    (
    	SELECT  replace(`json`,"$","") AS tmp_json,json
    	FROM {source_table}
    	WHERE ds = '{execution_date}'
    ) t
    """


####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    #插入数据
    spark.sql(insert_sql)

if __name__ == '__main__':
    main()