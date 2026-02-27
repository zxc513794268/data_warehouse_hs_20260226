#!/usr/bin/python
# -*- coding: utf-8 -*-
# **************************************************************************************************
# Program Name          : ads_sa_user_profile_app_attribute_di.py
# Program Version       : V1.00
# Function Description  : ads_user_profile
# Business Description  : sahm 用户标签-核心行为
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2024-06-12
# Data Source           :
# LOG                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime


def main():
    ####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_user_profile_app_attribute_di").enableHiveSupport().getOrCreate()
    ####===================================================================Parameter==========================================================================================####
    dws = 'sahm_dws'
    dwd = 'sahm_dwd'
    ads = 'sahm_ads'
    start_date = sys.argv[1]
    t_target = 'ads_sa_user_profile_app_attribute_di'

    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'

    dwd_sas_trd_sensors_event_data_di = 'dwd_sas_trd_sensors_event_data_di'

    is_init_rdd = spark.sql(f"""
        select ds from {ads}.{t_target} where ds=date_sub('{start_date}',1) limit 1
    """).select("ds").rdd

    # 启动数据初始化--神策全表查询获取
    user_last_time_init = f"""
    SELECT
        t.member_id
        ,coalesce(t2.last_app_login_time,t3.last_app_login_time) as last_app_login_time   -- 最近一次登录时间
        ,coalesce(round(t1.last_app_usage_time/60,2),t3.last_app_usage_time) as  last_app_usage_time -- 最近一次使用时长:min级,2位小数
        ,coalesce(t4.last_view_acct_page_time,t3.last_view_acct_page_time) as last_view_acct_page_time
    FROM {dws}.{dws_sas_pty_user_info_df} t 
    LEFT JOIN 
    (
        select  distinct_id as member_id  
        ,max_by(get_json_object(replace(`event_json`,"$",""),"$.event_duration"),event_time) as last_app_usage_time 
        from {dwd}.{dwd_sas_trd_sensors_event_data_di}  
        where ds>=(select max(ds) from {ads}.{t_target} where ds>=date_sub('{start_date}',29)) 
        and event_name='AppEnd'  
        group by distinct_id
    ) t1 on t.member_id=t1.member_id
    LEFT JOIN
    (
        select  
            distinct_id as member_id 
            ,max(event_time ) as last_app_login_time 
            from {dwd}.{dwd_sas_trd_sensors_event_data_di}   
        where ds>=(select max(ds) from {ads}.{t_target} where ds>=date_sub('{start_date}',29)) 
        and event_name in ('Signup_SignUp_Result', 'Login_SignUpLogin_Result')
        and get_json_object(event_json,"$.is_success")= '1'
        and platform_type in ('iOS', 'Android') 
        group by distinct_id
    ) t2 on t.member_id=t2.member_id
    left join
    (
        select member_id
            ,last_app_login_time
            ,last_app_usage_time
            ,last_view_acct_page_time
         from {ads}.{t_target} where ds=(select max(ds) from {ads}.{t_target})
    )t3
    on t.member_id=t3.member_id
    left join 
    (
        select  distinct_id as member_id  
            ,max(event_time) as last_view_acct_page_time
        from {dwd}.{dwd_sas_trd_sensors_event_data_di} 
        where (event_name like 'Acct%' or 
        event_name like 'Rekyc%'  or
        event_name like 'Contact%' or 
        event_name like 'NafathInfo%')
        group by distinct_id
    ) t4 on t.member_id=t4.member_id
    """
    user_last_time_di = f"""
    SELECT
        t.member_id
        ,coalesce(t2.last_app_login_time,a.last_app_login_time) as last_app_login_time    -- 最近一次登录时间
        ,coalesce(round(t1.last_app_usage_time/60,2),a.last_app_usage_time,0) as  last_app_usage_time -- 最近一次使用时长:min级,2位小数
        ,coalesce(t4.last_view_acct_page_time,a.last_view_acct_page_time) as last_view_acct_page_time
    FROM  {dws}.{dws_sas_pty_user_info_df} t
    LEFT JOIN 
    (   select
            member_id
            ,last_app_login_time
            ,last_app_usage_time
            ,last_view_acct_page_time
        from  {ads}.{t_target}
        where ds=date_sub('{start_date}',1)
    ) a  on t.member_id=a.member_id
    LEFT JOIN 
    (
        select  distinct_id as member_id  
        ,max_by(get_json_object(replace(`event_json`,"$",""),"$.event_duration"),event_time) as last_app_usage_time 
        from {dwd}.{dwd_sas_trd_sensors_event_data_di} 
        where  ds='{start_date}'
        and event_name='AppEnd'  
        group by distinct_id
    ) t1 on t.member_id=t1.member_id
    LEFT JOIN
    (
        select  
            distinct_id as member_id 
            ,max(event_time ) as last_app_login_time 
        from {dwd}.{dwd_sas_trd_sensors_event_data_di}  
        where ds='{start_date}'
        and event_name in ('Signup_SignUp_Result', 'Login_SignUpLogin_Result')
        and get_json_object(event_json,"$.is_success")= '1'
        and platform_type in ('iOS', 'Android') 
        group by distinct_id
    ) t2 on t.member_id=t2.member_id
    left join 
    (
        select  distinct_id as member_id  
            ,max(event_time) as last_view_acct_page_time
        from {dwd}.{dwd_sas_trd_sensors_event_data_di} 
        where  ds='{start_date}'
        and (event_name like 'Acct%' or 
        event_name like 'Rekyc%'  or
        event_name like 'Contact%' or 
        event_name like 'NafathInfo%')
        group by distinct_id
    ) t4 on t.member_id=t4.member_id
    """

    # 用户近30天内启动次数&日均使用时长统计,初始化
    last_30_days_init = f"""
    select
        distinct_id as member_id
        ,count(case
                when ds between date_sub('{start_date}',6) and '{start_date}' 
                and event_name='AppStart' then distinct_id end
        ) as number_of_app_launches_in_last_7_days                  -- 最近7天启动次数
        ,count(case 
                when event_name='AppStart' then distinct_id end
        ) as number_of_app_launches_in_last_30_days                 -- 最近30天启动次数
        ,count(case
                when ds =date_sub('{start_date}',6)
                and event_name='AppStart' then distinct_id end
        ) as number_of_app_launches_in_last_7th_day                  -- 前第7天启动次数
        ,count(case 
                when ds =date_sub('{start_date}',29) and event_name='AppStart' then distinct_id end
        ) as number_of_app_launches_in_last_30th_day                 -- 前第30天启动次数

        ,round(sum(case 
        when  event_name='AppEnd' and ds between date_sub('{start_date}',6) and '{start_date}' 
        then get_json_object(replace(`event_json`,"$",""),"$.event_duration") end
        )/(60*7),2) 
        as average_daily_app_usage_time_in_last_7_days
        ,round(sum(case 
        when  event_name='AppEnd' 
        then get_json_object(replace(`event_json`,"$",""),"$.event_duration") end
        )/(60*30),2) 
        as average_daily_app_usage_time_in_last_30_days             -- 最近30天日均使用时长(分钟级，2位小数)      


        ,round(sum(case 
        when  event_name='AppEnd' and ds =date_sub('{start_date}',6)
        then get_json_object(replace(`event_json`,"$",""),"$.event_duration") end
        )/(60),2) 
        as app_usage_time_in_last_7th_day              -- 前第7天日均使用时长(分钟级，2位小数) 
        ,round(sum(case 
        when  ds =date_sub('{start_date}',29) and event_name='AppEnd' 
        then get_json_object(replace(`event_json`,"$",""),"$.event_duration") end
        )/(60),2) 
        as app_usage_time_in_last_30th_day             -- 前第30天日均使用时长(分钟级，2位小数)      
    from {dwd}.{dwd_sas_trd_sensors_event_data_di}
    where ds between  date_sub('{start_date}',29) and '{start_date}'
    and event_name in ('AppEnd','AppStart')
    group by distinct_id
    """
    # 用户任务当天启动次数&日均使用时长
    last_30_days_di = f"""
    select
    t.member_id
    ,coalesce(a.number_of_app_launches_in_last_6_days,0)+coalesce(t1.number_cur_day,0)      as number_of_app_launches_in_last_7_days
    ,coalesce(a.number_of_app_launches_in_last_29_days,0)+coalesce(t1.number_cur_day,0)     as number_of_app_launches_in_last_30_days
    ,round(coalesce(a.app_usage_time_in_last_6_day,0)+coalesce(t1.average_cur_day,0)/7,2)   as average_daily_app_usage_time_in_last_7_days
    ,round(coalesce(a.app_usage_time_in_last_29_day)+coalesce(t1.average_cur_day)/30,2)     as average_daily_app_usage_time_in_last_30_days
    ,coalesce(t1.number_of_app_launches_in_last_7th_day,0)                                  as number_of_app_launches_in_last_7th_day
    ,coalesce(t1.number_of_app_launches_in_last_30th_day,0)                                 as number_of_app_launches_in_last_30th_day
    ,coalesce(t1.app_usage_time_in_last_7th_day,0)                                          as app_usage_time_in_last_7th_day
    ,coalesce(t1.app_usage_time_in_last_30th_day,0)                                         as app_usage_time_in_last_30th_day
    FROM  {dws}.{dws_sas_pty_user_info_df} t
    LEFT JOIN 
    (   select
            member_id
            ,number_of_app_launches_in_last_7_days - coalesce(number_of_app_launches_in_last_7th_day,0) as number_of_app_launches_in_last_6_days
            ,number_of_app_launches_in_last_30_days - coalesce(number_of_app_launches_in_last_30th_day,0) as number_of_app_launches_in_last_29_days
            ,average_daily_app_usage_time_in_last_7_days*7-coalesce(app_usage_time_in_last_7th_day,0) as app_usage_time_in_last_6_day
            ,average_daily_app_usage_time_in_last_30_days*30-coalesce(app_usage_time_in_last_30th_day,0) as app_usage_time_in_last_29_day
        from  {ads}.{t_target}
        where ds=date_sub('{start_date}',1)
    ) a  on t.member_id=a.member_id
    left join
    (
    select
        distinct_id as member_id
        ,count(case
                when ds='{start_date}' and event_name='AppStart' then distinct_id end
        ) as number_cur_day                  -- 当天启动次数
        ,round(sum(case 
        when  ds='{start_date}' and event_name='AppEnd' then get_json_object(replace(`event_json`,"$",""),"$.event_duration") end
        )/(60),2) 
        as average_cur_day             -- 当天使用时长(分钟级,2位小数)
        ,count(case
                when ds=date_sub('{start_date}',7) and event_name='AppStart' then distinct_id end
        ) as number_of_app_launches_in_last_7th_day                  -- 前第7天启动次数
        ,round(sum(case 
        when  ds=date_sub('{start_date}',7) and event_name='AppEnd' then get_json_object(replace(`event_json`,"$",""),"$.event_duration") end
        )/(60),2) 
        as app_usage_time_in_last_7th_day             -- 前第7天日均使用时长(分钟级,2位小数)

        ,count(case
                when ds=date_sub('{start_date}',30) and event_name='AppStart' then distinct_id end
        ) as number_of_app_launches_in_last_30th_day                  -- 前第30天启动次数
        ,round(sum(case 
        when  ds=date_sub('{start_date}',30) and event_name='AppEnd' then get_json_object(replace(`event_json`,"$",""),"$.event_duration") end
        )/(60),2) 
        as app_usage_time_in_last_30th_day             -- 前第30天日均使用时长(分钟级,2位小数)
    from {dwd}.{dwd_sas_trd_sensors_event_data_di}
    where ds in ('{start_date}',date_sub('{start_date}',7),date_sub('{start_date}',30))
    and event_name in ('AppEnd','AppStart')
    group by distinct_id
    ) t1
    on t.member_id=t1.member_id
    """

    insert_sql = f"""
    insert overwrite table {ads}.{t_target}
    SELECT
         t.member_id                                                    as member_id
        ,hs_no
        ,bss_id as account_owner_id
        ,coalesce(t1.number_of_app_launches_in_last_7_days,0)           as number_of_app_launches_in_last_7_days
        ,coalesce(t1.number_of_app_launches_in_last_30_days,0)          as number_of_app_launches_in_last_30_days
        ,t2.last_app_login_time                                         as last_app_login_time
        ,coalesce(t1.average_daily_app_usage_time_in_last_30_days,0)    as average_daily_app_usage_time_in_last_30_days
        ,coalesce(t1.average_daily_app_usage_time_in_last_7_days,0)     as average_daily_app_usage_time_in_last_7_days
        ,coalesce(t2.last_app_usage_time,0)                             as last_app_usage_time
        ,coalesce(t1.number_of_app_launches_in_last_7th_day,0)          as number_of_app_launches_in_last_7th_day
        ,coalesce(t1.number_of_app_launches_in_last_30th_day,0)         as number_of_app_launches_in_last_30th_day
        ,coalesce(t1.app_usage_time_in_last_7th_day,0)                  as app_usage_time_in_last_7th_day
        ,coalesce(t1.app_usage_time_in_last_30th_day,0)                 as app_usage_time_in_last_30th_day
        ,t2.last_view_acct_page_time                                    as last_view_acct_page_time
        ,'system'                                                       as created_by
        ,'system'                                                       as updated_by
        ,now()                                                          as created_time
        ,now()                                                          as updated_time
        ,'{start_date}'                                                 as ds
    FROM {dws}.{dws_sas_pty_user_info_df} t
    LEFT JOIN last_30_days_tmp t1 ON t.member_id=t1.member_id
    LEFT JOIN user_last_time_tmp t2 ON t.member_id=t2.member_id
    """
    ####=========================================================================Code======================================================================================================####
    if  is_init_rdd.isEmpty():
        # 无法获取上一个分区数据,走初始化
        print("执行初始化")
        spark.sql(user_last_time_init).createOrReplaceTempView("user_last_time_tmp")
        spark.sql(last_30_days_init).createOrReplaceTempView("last_30_days_tmp")
    else:
        # 做日增更新
        print("执行日增跑数")
        spark.sql(user_last_time_di).createOrReplaceTempView("user_last_time_tmp")
        spark.sql(last_30_days_di).createOrReplaceTempView("last_30_days_tmp")
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    # 插入数据
    spark.sql(insert_sql)


main()
