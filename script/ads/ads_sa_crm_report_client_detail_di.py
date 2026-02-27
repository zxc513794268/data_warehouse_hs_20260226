#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_crm_report_client_detail_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  :
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Seven
# Create Date           : 2023-06-16
# Data Source           : dwd_sas_var_us_security_definition_df,dwd_sas_pty_customer_base_info_df,dwd_sas_pty_customer_address_info_df,dim_sa_pub_trade_date_df
# Log                   :
# **************************************************************************************************


import datetime
import calendar
from pyspark.sql import SparkSession
import sys


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_crm_report_client_detail_di").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter =====================================================================================####

    # defined variable
    last_date = str(sys.argv[1])
    target_table = 'sahm_ads.ads_sa_crm_report_client_detail_di'
    dwd_sas_trd_market_visit_log_di = 'sahm_dwd.dwd_sas_trd_market_visit_log_di'
    dwd_sas_var_us_security_definition_df = 'sahm_dwd.dwd_sas_var_us_security_definition_df'
    dwd_sas_pty_customer_base_info_df = 'sahm_dwd.dwd_sas_pty_customer_base_info_df'
    dwd_sas_pty_customer_address_info_df = 'sahm_dwd.dwd_sas_pty_customer_address_info_df'
    dim_sa_pub_trade_date_df = 'sahm_dim.dim_sa_pub_trade_date_df'
    dwd_sas_pty_member_df = 'sahm_dwd.dwd_sas_pty_member_df'
    # Query variable


    ####=========================================================================SQL==========================================================================================####

    total_date = f"""
    select 
    f.sa_trade_status,
    f.us_trade_status,
    memberid as member_id,
    h.hs_no,
    sid,
    c.name,
    d.address  address,
    imei,
    clienttype as client_type,
    markettype as market_type,
    case when markettype='Saudi' and  hqsaudipermission = 1 then 'SA1'
     when markettype='Saudi' and  hqsaudipermission = 2 then 'SA2'
     when markettype='Saudi' and  hqsaudipermission = 3 then 'SA3'
     when markettype='US' and datatype in (20003,20010,20011) and hqusoptionpermission = 1 then 'OPTIONS'
     when markettype='US' and datatype not  in (20003,20010,20011)  and depthbookflag = 1 and depthbooktotalviewpermission=1 then 'TOTALVIEW'
     when markettype='US' and datatype not  in (20003,20010,20011)  and (depthbookflag != 1 or depthbookflag is null) and hquspermission = 1 then 'BASIC'
     when markettype='US' and datatype not  in (20003,20010,20011)  and (depthbookflag != 1 or depthbookflag is null) and hquspermission = 2 then 'ALLUS'
     else '-99'
    end  as hq_permission,
    case when markettype='Saudi' then ''
     when markettype='US' and b.market_type = 1 then 'NAS'
     when markettype='US' and b.market_type = 2 then 'NYS'
     when markettype='US' and b.market_type = 3 then 'ASE'
     else null
    end as exchange,
    datatype as data_type,
    securitycode as security_code,
    a.source,
    a.country,
    ip,
    '' as remark,
    '' as features,
    origindaytime,
    realdaytime as visited_time,
    `current_timestamp`() as created_time
    from {dwd_sas_trd_market_visit_log_di} a 
    left join {dwd_sas_var_us_security_definition_df} b  on split(a.securitycode,',')[0] = b.stock_code
    left join {dwd_sas_pty_customer_base_info_df} c on a.memberid = c.member_id and c.status = 1
    left join {dwd_sas_pty_customer_address_info_df} d on a.memberid = d.member_id and  d.address_type=2003 and d.status = 1
    left join {dim_sa_pub_trade_date_df} f on a.realday = f.trade_date
    join {dwd_sas_pty_member_df} h on  a.memberid = h.id and h.status = 1
    where a.ds = '{last_date}'
    """

    total_date_sa = f"""
    select 
    member_id,
    hs_no,
    sid,
    name,
    address,
    imei,
    client_type,
    market_type,
    hq_permission,
    `exchange`,
    data_type,
    security_code,
    source,
    country,
    ip,
    remark,
    features,
    origindaytime,
    created_time,
    row_number() over (partition by member_id,client_type,to_date(visited_time),hq_permission order by visited_time) rn 
    from total_date
    where hq_permission != '-99' and market_type = 'Saudi' and member_id is not null and sa_trade_status = 1
    """

    total_date_us = f"""
    select 
    member_id,
    hs_no,
    sid,
    name,
    address,
    imei,
    client_type,
    market_type,
    hq_permission,
    `exchange`,
    data_type,
    security_code,
    source,
    country,
    ip,
    remark,
    features,
    origindaytime,
    created_time,
    row_number() over (partition by member_id,client_type,to_date(visited_time),hq_permission,country,`exchange` order by visited_time) rn 
    from total_date
    where hq_permission != '-99' and data_type not in (20003,20010,20011) and market_type = 'US' and member_id is not null and  `exchange` in ("NYS","NAS","ASE") and security_code is not null
    and country is not null and date_format(visited_time,'HH') >='04' and date_format(visited_time,'HH') <= '20' and us_trade_status = 1
    """

    total_date_usopt = f"""
    select 
    member_id,
    hs_no,
    sid,
    name,
    address,
    imei,
    client_type,
    market_type,
    hq_permission,
    `exchange`,
    data_type,
    security_code,
    source,
    country,
    ip,
    remark,
    features,
    origindaytime,
    created_time,
    row_number() over (partition by member_id,client_type,to_date(visited_time),hq_permission,country order by visited_time) rn 
    from total_date
    where hq_permission != '-99' and hq_permission = 'OPTIONS' and market_type = 'US' and member_id is not null and security_code is not null
    and country is not null and date_format(visited_time,'HH') >='04' and date_format(visited_time,'HH') <= '20' 
    and us_trade_status = 1
    """

    insert_sql = f"""
    insert overwrite table {target_table} partition(ds='{last_date}')
    select 
        member_id,
        hs_no,
        sid,
        name,
        sahm_decrypt_bss(address),
        imei,
        client_type,
        market_type,
        hq_permission,
        `exchange`,
        data_type,
        security_code,
        source,
        country,
        ip,
        remark,
        features,
        origindaytime,
        created_time,
        current_timestamp(),
        'hs_report',
        'hs_report',
        'hq_visit_log'
    from  total_date_sa where rn = 1
    union
    select 
        member_id,
        hs_no,
        sid,
        name,
        sahm_decrypt_bss(address),
        imei,
        client_type,
        market_type,
        hq_permission,
        `exchange`,
        data_type,
        security_code,
        source,
        country,
        ip,
        remark,
        features,
        origindaytime,
        created_time,
        current_timestamp(),
        'hs_report',
        'hs_report',
        'hq_visit_log'
    from  total_date_us where rn = 1    
    union
    select 
        member_id,
        hs_no,
        sid,
        name,
        sahm_decrypt_bss(address),
        imei,
        client_type,
        market_type,
        hq_permission,
        `exchange`,
        data_type,
        security_code,
        source,
        country,
        ip,
        remark,
        features,
        origindaytime,
        created_time,
        current_timestamp(),
        'hs_report',
        'hs_report',
        'hq_visit_log'
    from  total_date_usopt where rn = 1
    """
####==========================================================================Code===========================================================================================####

    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    spark.sql(total_date).createOrReplaceTempView("total_date")
    spark.sql(total_date_sa).createOrReplaceTempView("total_date_sa")
    spark.sql(total_date_us).createOrReplaceTempView("total_date_us")
    spark.sql(total_date_usopt).createOrReplaceTempView("total_date_usopt")
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
