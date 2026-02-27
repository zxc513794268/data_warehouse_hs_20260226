#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_crm_report_client_info_01_mi.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  :
# Parameter Description :
# Execution Frequency   ：month
# Author                : Seven
# Create Date           : 2023-06-16
# Data Source           : ads_sa_crm_report_client_detail_di,dwd_sas_pty_customer_address_info_df,dwd_sas_pty_customer_base_info_df,dwd_sas_agt_quote_statement_data_df,dwd_sas_agt_biz_access_control_df
# Log                   :
# **************************************************************************************************


from pyspark.sql import SparkSession
import sys


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_crm_report_client_info_02_mi").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter =====================================================================================####

    last_date = str(sys.argv[1])

    target_table = 'sahm_ads.ads_sa_crm_report_client_info_02_mi'
    ads_sa_crm_report_client_detail_di = 'sahm_ads.ads_sa_crm_report_client_detail_di'
    dwd_sas_pty_customer_address_info_df = 'sahm_dwd.dwd_sas_pty_customer_address_info_df'
    dwd_sas_pty_customer_base_info_df = 'sahm_dwd.dwd_sas_pty_customer_base_info_df'
    dwd_sas_agt_quote_statement_data_df = 'sahm_dwd.dwd_sas_agt_quote_statement_data_df'
    dwd_sas_agt_biz_access_control_df = 'sahm_dwd.dwd_sas_agt_biz_access_control_df'
    dwd_sas_agt_hq_permission_address_info_df = 'sahm_dwd.dwd_sas_agt_hq_permission_address_info_df'
    dwd_sa_pub_dict_region_sa_df = 'sahm_dwd.dwd_sa_pub_dict_region_sa_df'
    dwd_sas_pty_member_df = 'sahm_dwd.dwd_sas_pty_member_df'

    # Query variable
    curr_month = spark.sql(f"""
            select date_format(date_add('{last_date}',-18),'yyyy-MM') as curr_month
            """).first().curr_month

    start_date = spark.sql(f"""
            select date_format(date_add('{last_date}',-18),'yyyy-MM-16') as  start_date
            """).first().start_date

    end_date = spark.sql(f"""
            select  date_format(add_months('{start_date}',1),'yyyy-MM-15') as end_date
            """).first().end_date
    ####=========================================================================SQL==========================================================================================####

    base_date = f'''
        select 
        member_id,
        hs_no,
        address,
        market_type,
        hq_permission,
        `exchange`,
        case when client_type in (1,2) then 'Mobile'
            else 'online' end client_type,
        date_format(visited_time,'yyyy-MM-dd') visited_time
        from 
        {ads_sa_crm_report_client_detail_di}
        where ds >= date_add('{start_date}' , -7)
                    and ds <= date_add('{end_date}' , 7)
                    and visited_time >= '{start_date}'
                    and date_format(visited_time,'yyyy-MM-dd') <= '{end_date}' and client_type in (1,2,7,8,15)

    '''

    # NYSE CTA
    base_date_1 = '''
        select member_id,hs_no,`exchange`,min(visited_time) mintime,max(visited_time) maxtime,count(distinct client_type) terminal
        from base_date 
        where  hq_permission= 'ALLUS' and market_type = 'US' and `exchange` IN ('NYS', 'ASE')
        group by member_id,hs_no,`exchange`
        '''

    insert_sql_1 = f'''
    select 
    a.member_id,
    a.hs_no,
    concat(substr('{curr_month}',0,4),substr('{curr_month}',6,2)),
    '001' as rep_obj,
    c.name,
    nvl(d.name,c.english_name),
    case when e.member_id is null then '001' else '002' end  as client_type,
    '',
    'NYSE CTA' as product_name,
    a.exchange,
    sahm_decrypt_platform(nvl(d.address,nvl(b.address,'-'))) as addr,
    '' as addr_2,
    '' as addr_3,
    nvl(f.city,nvl(b.city,'-')) as city,
    nvl(f.district,nvl(b.district,'-')) as state,
    b.postal_code as zip,
    nvl(d.country_code,nvl(f.country,nvl(c.nationality_code,g.country_code)) ) ,
    0,
    1 as unit,
    'USD' as money_type,
    1,
    1,
    '001',
    date_format(a.mintime,'yyyyMMdd'),
    date_format(a.maxtime,'yyyyMMdd'),
    '001'  as free_flag,
    0 as version_type,
    0 as is_professional_investor,
    0 as  first_visit_flag
    from base_date_1 a 
    left join {dwd_sas_pty_customer_address_info_df} b 
        on a.member_id = b.member_id and  b.address_type  =2003 and b.status = 1

    left join {dwd_sas_pty_customer_base_info_df} c 
        on a.member_id = c.member_id and c.status = 1
    left join {dwd_sas_agt_quote_statement_data_df} d 
        on a.member_id = d.member_id and d.type = 0 and d.status = 1
    left join (select member_id from {dwd_sas_agt_biz_access_control_df} 
    where biz_type='QUOTATION_REPORT_US_NYSE_CTA' and  status=1  and control_type = 1) e 
        on a.member_id = e.member_id
    left join (
    select   a.member_id ,a.country, if(a.flag_bit & 1 >0 , a.city, b.name) as city, a.district  from {dwd_sas_agt_hq_permission_address_info_df} a left join {dwd_sa_pub_dict_region_sa_df} b 
    on a.city = b.id 
    where a.type = 1 and a.sub_type = 3 and a.status = 1 and b.deleted = 0     
    ) f on a.member_id = f.member_id
    left join {dwd_sas_pty_member_df} g on a.member_id = g.id and g.status = 1 

        '''

    # Nasdaq UTP
    base_date_2 = '''
        select member_id,hs_no,min(visited_time) mintime,max(visited_time) maxtime,count(distinct client_type) terminal
        from base_date 
        where  hq_permission= 'ALLUS' and market_type = 'US' and `exchange` = 'NAS'
        group by member_id,hs_no
        '''

    insert_sql_2 = f'''
              select 
    a.member_id,
    a.hs_no,
    concat(substr('{curr_month}',0,4),substr('{curr_month}',6,2)),
    '001' as rep_obj,
    c.name,
    nvl(d.name,c.english_name),
    case when e.member_id is null then '001' else '002' end  as client_type,
    '',
    'Nasdaq UTP' as product_name,
    '-',
    sahm_decrypt_platform(nvl(d.address,nvl(b.address,'-'))) as addr,
    '' as addr_2,
    '' as addr_3,
    nvl(f.city,nvl(b.city,'-')) as city,
    nvl(f.district,nvl(b.district,'-')) as state,
    b.postal_code as zip,
    nvl(d.country_code,nvl(f.country,nvl(c.nationality_code,g.country_code)) ) ,
    0,
    1 as unit,
    'USD' as money_type,
    1,
    1,
    '001',
    date_format(a.mintime,'yyyyMMdd'),
    date_format(a.maxtime,'yyyyMMdd'),
    '001'  as free_flag,
    0 as version_type,
    0 as is_professional_investor,
    0 as  first_visit_flag
    from base_date_2 a 
    left join {dwd_sas_pty_customer_address_info_df} b 
        on a.member_id = b.member_id and  b.address_type  =2003 and b.status = 1

    left join {dwd_sas_pty_customer_base_info_df} c 
        on a.member_id = c.member_id and c.status = 1
    left join {dwd_sas_agt_quote_statement_data_df} d 
        on a.member_id = d.member_id and d.type = 0 and d.status = 1
    left join (select member_id from {dwd_sas_agt_biz_access_control_df} 
    where biz_type='QUOTATION_REPORT_US_NASDAQ_UTP' and  status=1  and control_type = 1) e 
        on a.member_id = e.member_id
    left join (
    select   a.member_id ,a.country, if(a.flag_bit & 1 >0 , a.city, b.name) as city, a.district  from {dwd_sas_agt_hq_permission_address_info_df} a left join {dwd_sa_pub_dict_region_sa_df} b 
    on a.city = b.id 
    where a.type = 1 and a.sub_type = 3 and a.status = 1 and b.deleted = 0     
    ) f on a.member_id = f.member_id
    left join {dwd_sas_pty_member_df} g on a.member_id = g.id and g.status = 1 
        '''
    # NONPRO
    base_date_3 = '''
            select member_id,hs_no,min(visited_time) mintime,max(visited_time) maxtime,count(distinct client_type) terminal
            from base_date 
            where  hq_permission= 'OPTIONS' and market_type = 'US' 
            group by member_id,hs_no
            '''

    insert_sql_3 = f'''
                  select 
        a.member_id,
        a.hs_no,
        concat(substr('{curr_month}',0,4),substr('{curr_month}',6,2)),
        '001' as rep_obj,
        c.name,
        nvl(d.name,c.english_name),
        case when e.member_id is null then '001' else '002' end  as client_type,
        '',
        'NONPRO' as product_name,
        '-',
    sahm_decrypt_platform(nvl(d.address,nvl(b.address,'-'))) as addr,
    '' as addr_2,
    '' as addr_3,
    nvl(f.city,nvl(b.city,'-')) as city,
    nvl(f.district,nvl(b.district,'-')) as state,
    b.postal_code as zip,
    nvl(d.country_code,nvl(f.country,nvl(c.nationality_code,g.country_code)) ) ,
        0,
        1 as unit,
        'USD' as money_type,
        1,
        1,
        '001',
        date_format(a.mintime,'yyyyMMdd'),
        date_format(a.maxtime,'yyyyMMdd'),
        '001'  as free_flag,
        0 as version_type,
        0 as is_professional_investor,
        0 as  first_visit_flag
        from base_date_3 a 
        left join {dwd_sas_pty_customer_address_info_df} b 
            on a.member_id = b.member_id and  b.address_type  =2003 and b.status = 1
        left join {dwd_sas_pty_customer_base_info_df} c 
            on a.member_id = c.member_id and c.status = 1
        left join {dwd_sas_agt_quote_statement_data_df} d 
            on a.member_id = d.member_id and d.type = 0 and d.status = 1
        left join (select member_id from {dwd_sas_agt_biz_access_control_df} 
        where biz_type='QUOTATION_REPORT_US_OPTIONS' and  status=1 and control_type = 1) e 
            on a.member_id = e.member_id
        left join (
        select   a.member_id ,a.country, if(a.flag_bit & 1 >0 , a.city, b.name) as city, a.district  from {dwd_sas_agt_hq_permission_address_info_df} a left join {dwd_sa_pub_dict_region_sa_df} b 
        on a.city = b.id 

        where a.type = 1 and a.sub_type = 3 and a.status = 1 and b.deleted = 0     
        ) f on a.member_id = f.member_id
        left join {dwd_sas_pty_member_df} g on a.member_id = g.id and g.status = 1 
            '''


    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    spark.sql(base_date).createOrReplaceTempView("base_date")
    spark.sql(base_date_1).createOrReplaceTempView("base_date_1")
    spark.sql(insert_sql_1).createOrReplaceTempView("insert_sql_1")
    spark.sql(base_date_2).createOrReplaceTempView("base_date_2")
    spark.sql(insert_sql_2).createOrReplaceTempView("insert_sql_2")
    spark.sql(base_date_3).createOrReplaceTempView("base_date_3")
    spark.sql(insert_sql_3).createOrReplaceTempView("insert_sql_3")

    spark.sql(f'''
        insert overwrite table {target_table} partition(ds)
        select *,current_date,'{curr_month}' from insert_sql_3
            union all 
        select *,current_date,'{curr_month}' from insert_sql_2
            union all 
        select *,current_date,'{curr_month}' from insert_sql_1
        ''')


if __name__ == '__main__':
    main()
