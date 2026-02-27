#!/usr/bin/python
# -*- coding: utf-8 -*-
# CREATE EXTERNAL TABLE IF NOT EXISTS ads_sa_data_sensors_active_summary_di(
#      `init_date`           STRING         COMMENT  '数据日期'
#     ,`device_cnt`          INT            COMMENT  '活跃设备数'
#     ,`device_add`          INT            COMMENT  '当天新增设备数'
#     ,`visit_device_cnt`    INT            COMMENT  '游客设备数量'
#     ,`visit_device_ratio`  DECIMAL(22,5)  COMMENT  '游客设备数占比:游客设备数/活跃设备数'
#     ,`user_cnt`            INT            COMMENT  '活跃用户数'
#     ,`user_add`            INT            COMMENT  '当天新增活跃用户数'
#     ,`active_user_ratio`   DECIMAL(22,5)  COMMENT  '新增活跃用户占比:新增活跃用户数/活跃用户数'
#     ,`created_by`          STRING         COMMENT  '创建人'
#     ,`updated_by`          STRING         COMMENT  '更新人'
#     ,`created_time`        TIMESTAMP      COMMENT  '创建时间'
#     ,`updated_time`        TIMESTAMP      COMMENT  '更新时间'
# )
# COMMENT 'sahm Data展业报表--神策活跃用户统计'
# PARTITIONED BY (
#   `ds` string)
# ROW FORMAT SERDE
# 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
# STORED AS INPUTFORMAT
# 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
# OUTPUTFORMAT
# 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
# LOCATION
# 's3://sa-hs-onedata-feature/batch/sahm_ads/ads_sa_data_sensors_active_summary_di'
#**************************************************************************************************
# Program Name          : ads_sa_data_sensors_active_summary_di.py
# Program Version       : V1.00
# Function Description  : ads_data_script
# Business Description  : sahm DATA展业--神策活跃用户统计
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2023-08-22
# Data Source           :
# LOG                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime

def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_data_sensors_active_summary_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    start_date = str(sys.argv[1])
    #start_date = '2023-01-05'
    t_target = 'ads_sa_data_sensors_active_summary_di'

    #神策事件日志表
    dwd_sas_trd_sensors_event_data_di = 'dwd_sas_trd_sensors_event_data_di'


####===================================================================SQL==========================================================================================####
    insert_sql = f"""
    INSERT OVERWRITE TABLE {ads}.{t_target} partition(ds)
    SELECT  '{start_date}'                      AS init_date
           ,device_cnt
           ,device_add
           ,visit_device_cnt
           ,nvl(visit_device_cnt/device_cnt,0)  AS visit_device_ratio   -- 游客设备数占比
           ,user_cnt
           ,user_add
           ,nvl(user_add/user_cnt,0)            AS active_user_ratio    -- 新增活跃用户占比
           ,'system'                            AS created_by
           ,'system'                            AS updated_by
           ,now()                               AS created_time
           ,now()                               AS updated_time
           ,'{start_date}'                     AS ds
    FROM
    (
    	SELECT
    	       COUNT(distinct device_id)                                                       AS device_cnt -- 活跃设备数
    	       ,COUNT(distinct CASE WHEN is_first_day = 1 THEN device_id end)                  AS device_add -- 当天新增设备数
    	       ,COUNT(distinct CASE WHEN is_first_day = 1 AND is_login = 0 THEN device_id end) AS visit_device_cnt -- 游客设备数量
    	       ,COUNT(distinct user_id)                                                        AS user_cnt -- 活跃用户数
    	       ,COUNT(distinct CASE WHEN is_first_day = 1 THEN user_id end)                    AS user_add -- 当天新增活跃用户数
    	FROM {dwd}.{dwd_sas_trd_sensors_event_data_di}
    	WHERE ds = '{start_date}'
    	AND event_name = 'AppStart'
    ) t
    """
####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    #插入数据
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
