#!/usr/bin/python
# -*- coding: utf-8 -*-
#**************************************************************************************************
# Program Name          : ads_sa_data_member_advertising_df.py
# Program Version       : V1.00
# Function Description  : ads_data_script
# Business Description  : sahm DATA展业
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2023-07-15
# Data Source           :
# LOG                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime

def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_data_member_advertising_df").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    start_date = str(sys.argv[1])
    #start_date = '2023-01-05'
    t_target = 'ads_sa_data_member_advertising_df'

    #用户信息表
    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'

    #用户首次行为表
    dws_sas_pub_user_first_data_df = 'dws_sas_pub_user_first_data_df'

    #出入金记录
    dws_sas_trd_client_asset_jour_inf_di = 'dws_sas_trd_client_asset_jour_inf_di'

    #AF广告数据
    dwd_sa_appsflyer_in_app_events_report_di = 'dwd_sa_appsflyer_in_app_events_report_di'

    #汇率表
    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'
    #SAR换汇USD,汇率取账面汇率
    SARToUSDRate = spark.sql(f""" SELECT max(if(calculate_method=0,rate,1/rate)) as rate FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
            WHERE balance_log_date = '{start_date}'
            AND dest_money_type = 4     -- 兑换目标币种
            AND origin_money_type=32    -- 原币种
            AND exchange_rate_type = 2  -- 使用账面汇率,2-账面汇率,4-结算汇率
            group by rate"""
            ).select("rate").rdd.max()[0]
    #HKD换汇USD,汇率取账面汇率
    HKDToUSDRate = spark.sql(f""" SELECT max(if(calculate_method=0,rate,1/rate)) as rate FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
            WHERE balance_log_date = '{start_date}'
            AND dest_money_type = 4     -- 兑换目标币种
            AND origin_money_type=2     -- 原币种
            AND exchange_rate_type = 2  -- 使用账面汇率,2-账面汇率,4-结算汇率
            group by rate"""
            ).select("rate").rdd.max()[0]

####===================================================================SQL==========================================================================================####

    sql_dwd_sa_appsflyer_in_app_events_report_di = f"""
    SELECT  `appsflyer_id`
        ,SUBSTR(get_json_object(event_value,'$.rID'),1,LENGTH(get_json_object(event_value,'$.rID'))-5) as `member_id`
        ,install_time
        ,to_date(`install_time`) as install_date
        ,`region`
        ,`country_code`
        ,`city`
        ,`postal_code`
        ,`dma`
        ,`ip`
        ,`operator`
        ,`carrier`
        ,`language`
        ,`advertising_id`
        ,`imei`
        ,`platform`
        ,`os_version`
        ,`app_id`
        ,`app_name`
        ,`bundle_id`
        ,get_json_object(event_value,'$.Market') as `market`
        ,`event_name`
        ,`event_time`
        ,to_date(`event_time`) as event_date
        ,`partner`
        ,`campaign`
        ,`campaign_id`
        ,`media_source`
        ,`Channel`
        ,`event_revenue_currency`
        ,get_json_object(event_value,'$.deposit_amount') as deposit_amount
        ,`event_value`
        ,`event_source`
    FROM {dwd}.{dwd_sa_appsflyer_in_app_events_report_di}
    where ds<='{start_date}'
    and app_id IN ('com.vcfc.alsahm', 'id1630074503')
    and event_name IN ('install', 'app_sign_in_new_user','app_sign_in_old_user', 'accSuccess','first_accsuccess', 'firstDepSuccess','depSuccess', 'firstTransferSuccess', 'transferSuccess','firstAssetsSuccess','assetsSuccess')
    """
    #af激活/注册/开户/入金/转股/入资事件数据
    sql_af_event = f"""
    SELECT
            appsflyer_id
            ,member_id
            ,MIN(if(rn=1 and event_name = 'app_sign_in_new_user',install_date,null))            AS af_install_date
            ,MIN(if(rn=1 and event_name = 'app_sign_in_new_user',event_date,null))              AS af_reg_date
            ,MIN(if(rn=1 and event_name = 'app_sign_in_new_user',campaign_id,null))             AS af_reg_campainid
            ,MIN(if(rn=1 and event_name = 'app_sign_in_new_user',partner,null))                 AS af_reg_partner
            ,MIN(if(rn=1 and event_name = 'app_sign_in_new_user',media_source,null))            AS af_reg_mediasource
            ,MIN(if(rn=1 and event_name = 'app_sign_in_old_user',event_date,null))              AS af_first_login_date
            ,MIN(if(rn=1 and event_name = 'first_accsuccess',event_date,null))                   AS af_first_open_date
            ,MIN(if(rn=1 and event_name = 'first_accsuccess',campaign_id,null))                  AS af_open_campainid
            ,MIN(if(rn=1 and event_name = 'first_accsuccess',partner,null))                      AS af_open_partner
            ,MIN(if(rn=1 and event_name = 'first_accsuccess',media_source,null))                 AS af_open_mediasource
            ,MIN(if(rn=1 and event_name = 'accSuccess' AND market = 'US',event_date,null))      AS af_open_date_us
            ,MIN(if(rn=1 and event_name = 'accSuccess' AND market = 'US',campaign_id,null))     AS af_open_campainid_us
            ,MIN(if(rn=1 and event_name = 'accSuccess' AND market = 'US',partner,null))         AS af_open_partner_us
            ,MIN(if(rn=1 and event_name = 'accSuccess' AND market = 'US',media_source,null))    AS af_open_mediasource_us
            ,MIN(if(rn=1 and event_name = 'accSuccess' AND market = 'Saudi',event_date,null))   AS af_open_date_sa
            ,MIN(if(rn=1 and event_name = 'accSuccess' AND market = 'Saudi',campaign_id,null))  AS af_open_campainid_sa
            ,MIN(if(rn=1 and event_name = 'accSuccess' AND market = 'Saudi',partner,null))      AS af_open_partner_sa
            ,MIN(if(rn=1 and event_name = 'accSuccess' AND market = 'Saudi',media_source,null)) AS af_open_mediasource_sa
            ,MIN(if(rn=1 and event_name = 'firstDepSuccess',event_date,null))                   AS af_deposit_date
            ,MIN(if(rn=1 and event_name = 'firstDepSuccess',campaign_id,null))                  AS af_deposit_campainid
            ,MIN(if(rn=1 and event_name = 'firstDepSuccess',partner,null))                      AS af_deposit_partner
            ,MIN(if(rn=1 and event_name = 'firstDepSuccess',media_source,null))                 AS af_deposit_mediasource
            ,SUM(if(rn=1 and event_name = 'firstDepSuccess',deposit_amount,0))                  AS af_deposit_amount
            ,SUM(if(event_name in('firstDepSuccess','depSuccess'),deposit_amount,0))            AS af_total_deposit_amount
            ,SUM(if(event_name in('firstDepSuccess','depSuccess'),1,0))                         AS af_deposit_cnt
            ,MIN(if(rn=1 and event_name = 'firstTransferSuccess',event_date,null))              AS af_transfer_date
            ,MIN(if(rn=1 and event_name = 'firstTransferSuccess',campaign_id,null))             AS af_transfer_campainid
            ,MIN(if(rn=1 and event_name = 'firstTransferSuccess',partner,null))                 AS af_transfer_partner
            ,MIN(if(rn=1 and event_name = 'firstTransferSuccess',media_source,null))            AS af_transfer_mediasource
            ,SUM(if(rn=1 and event_name = 'firstTransferSuccess',deposit_amount,0))             AS af_transfer_amount
            ,SUM(if(event_name in('firstTransferSuccess','transferSuccess'),deposit_amount,0))  AS af_total_transfer_amount
            ,SUM(if(event_name in('firstTransferSuccess','transferSuccess'),1,0))               AS af_transfer_cnt
            ,MIN(if(rn=1 and event_name = 'firstAssetsSuccess',event_date,null))                AS af_assets_in_date
            ,MIN(if(rn=1 and event_name = 'firstAssetsSuccess',campaign_id,null))               AS af_assets_in_campainid
            ,MIN(if(rn=1 and event_name = 'firstAssetsSuccess',partner,null))                   AS af_assets_in_partner
            ,MIN(if(rn=1 and event_name = 'firstAssetsSuccess',media_source,null))              AS af_assets_in_mediasource
            ,SUM(if(rn=1 and event_name = 'firstAssetsSuccess',deposit_amount,null))            AS af_assets_in_amount
            ,SUM(if(event_name in('firstAssetsSuccess','assetsSuccess'),deposit_amount,0))      AS af_total_assets_in_amount
            ,SUM(if(event_name in('firstAssetsSuccess','assetsSuccess'),1,0))                   AS af_assets_in_cnt
    FROM
    (
    	SELECT
            appsflyer_id
            ,install_date
    	    ,member_id
            ,region
            ,country_code
    	    ,imei
    	    ,market
    	    ,event_name
    	    ,event_time
    	    ,event_date
    	    ,`partner`
    	    ,campaign
    	    ,campaign_id
    	    ,media_source
    	    ,Channel
    	    ,deposit_amount
    	    ,ROW_NUMBER() OVER (PARTITION BY appsflyer_id,member_id,event_name,market ORDER BY event_time) AS rn
    	FROM tmp_dwd_sa_appsflyer_in_app_events_report_all
    	WHERE event_name IN ( 'app_sign_in_new_user','app_sign_in_old_user', 'accSuccess','first_accsuccess', 'firstDepSuccess','depSuccess', 'firstTransferSuccess', 'transferSuccess','firstAssetsSuccess','assetsSuccess')
    ) a
    GROUP BY  appsflyer_id,member_id
    """
    #用户自有入金/入股数据
    sql_deposit = f"""
    SELECT
        member_id
        ,min(case when business_type=1 and rn=1 then trade_date end)     AS deposit_date
        ,min(case when business_type=1 and rn=1 then actual_balance end) AS deposit_balance
        ,sum(if(business_type=1,1,0))                                    AS deposit_cnt
        ,sum(case when business_type=1 then actual_balance end)          AS deposit_total_balance
        ,min(case when business_type=3 and rn=1 then trade_date end)     AS transfer_date
        ,min(case when business_type=3 and rn=1 then actual_balance end) AS transfer_balance
        ,sum(if(business_type=3,1,0))                                    AS transfer_cnt
        ,sum(case when business_type=3 then actual_balance end)          AS total_transfer_balance
        ,min(trade_date)                                                 AS assets_in_date
        ,min_by(occur_time,actual_balance)                               AS assets_in_balance
        ,sum(if(business_type in (1,3),1,0))                             AS assets_in_cnt
        ,sum(case when business_type in (1,3) then actual_balance end)   AS assets_in_total_balance
    FROM
    (
        SELECT
            member_id
            ,business_type
            ,money_type
            ,trade_date
            ,occur_time
            ,case
                when money_type  = 'HKD' then actual_balance*{HKDToUSDRate}
                when money_type  = 'SAR' then actual_balance*{SARToUSDRate}
                else  actual_balance end  as actual_balance
            ,row_number() over(partition by member_id,business_type order by occur_time asc) as rn
        FROM {dws}.{dws_sas_trd_client_asset_jour_inf_di}
        WHERE ds='{start_date}'
        AND business_type in (1,3)
    ) t
    group by member_id
    """

    sql_all_user = f"""
    SELECT  t_event.appsflyer_id
           ,t_event.member_id
           ,info.hs_no
           ,info.bss_id                                 AS account_owner_id
           ,info.name                                   AS user_name
           ,t_install.af_install_date
           ,t_install.af_install_country
           ,t_install.af_install_campainid
           ,t_install.af_install_partner
           ,t_install.af_install_mediasource
           ,t_event.af_reg_date
           ,if(t_event.af_reg_date is not null,1,0)     AS is_af_reg
           ,t_event.af_reg_campainid
           ,t_event.af_reg_partner
           ,t_event.af_reg_mediasource
           ,t_event.af_first_login_date
           ,if(t_event.af_first_login_date is not null,1,0)     AS is_af_login
           ,t_event.af_first_open_date
           ,if(t_event.af_first_open_date is not null,1,0)     AS is_af_open
           ,t_event.af_open_campainid
           ,t_event.af_open_partner
           ,t_event.af_open_mediasource
           ,t_event.af_open_date_sa
           ,t_event.af_open_campainid_sa
           ,t_event.af_open_partner_sa
           ,t_event.af_open_mediasource_sa
           ,t_event.af_open_date_us
           ,t_event.af_open_campainid_us
           ,t_event.af_open_partner_us
           ,t_event.af_open_mediasource_us
           ,t_event.af_deposit_date
           ,if(t_event.af_deposit_date is not null,1,0)     AS is_af_first_deposit
           ,t_event.af_deposit_campainid
           ,t_event.af_deposit_partner
           ,t_event.af_deposit_mediasource
           ,t_event.af_deposit_amount
           ,t_event.af_deposit_cnt
           ,t_event.af_total_deposit_amount
           ,t_event.af_transfer_date
           ,if(t_event.af_transfer_date is not null,1,0)     AS is_af_first_transfer
           ,t_event.af_transfer_campainid
           ,t_event.af_transfer_partner
           ,t_event.af_transfer_mediasource
           ,nvl(t_event.af_transfer_amount,0)           AS af_transfer_amount
           ,nvl(t_event.af_transfer_cnt,0)              AS af_transfer_cnt
           ,nvl(t_event.af_total_transfer_amount,0)     AS af_total_transfer_amount
           ,t_event.af_assets_in_date
           ,if(t_event.af_assets_in_date is not null,1,0)     AS is_af_first_assets_in
           ,t_event.af_assets_in_campainid
           ,t_event.af_assets_in_partner
           ,t_event.af_assets_in_mediasource
           ,nvl(t_event.af_assets_in_amount,0)          AS af_assets_in_amount
           ,nvl(t_event.af_assets_in_cnt,0)             AS af_assets_in_cnt
           ,nvl(t_event.af_total_assets_in_amount,0)    AS af_total_assets_in_amount
           ,info.attribution_channel
           ,if(first.reg_date<='{start_date}',first.reg_date,null) as reg_date
           ,if(first.reg_date<='{start_date}',1,0)          AS is_reg
           ,if(first.reg_date<='{start_date}',info.reg_channel,null) as reg_channel
           ,if(first.reg_date<='{start_date}',info.reg_attribution_channel,null) as reg_attribution_channel
           ,if(first.login_date<='{start_date}',first.login_date,null) as  login_date
           ,if(first.login_date<='{start_date}',1,0)        AS is_login
           ,if(first.open_date<='{start_date}',first.open_date,null) as open_date
           ,if(first.open_date<='{start_date}',1,0)         AS is_open
           ,if(first.open_date<='{start_date}',info.open_channel,null) as open_channel
           ,if(first.open_date<='{start_date}',info.open_attribution_channel,null) as open_attribution_channel
           ,if(t_deposit.deposit_date is not null,info.deposit_channel,null) as deposit_channel
           ,if(t_deposit.deposit_date is not null,info.deposit_attribution_channel,null) as deposit_attribution_channel
           ,t_deposit.deposit_date
           ,if(t_deposit.deposit_date is not null,1,0)  AS is_deposit
           ,nvl(t_deposit.deposit_balance,0)            AS deposit_balance
           ,nvl(t_deposit.deposit_cnt,0)                AS deposit_cnt
           ,nvl(t_deposit.deposit_total_balance,0)      AS deposit_total_balance
           ,t_deposit.transfer_date
           ,if(t_deposit.transfer_date is not null,1,0) AS is_transfer
           ,nvl(t_deposit.transfer_balance,0)           AS transfer_balance
           ,nvl(t_deposit.transfer_cnt,0)               AS transfer_cnt
           ,nvl(t_deposit.total_transfer_balance,0)     AS total_transfer_balance
           ,t_deposit.assets_in_date
           ,if(t_deposit.assets_in_date is not null,1,0)  AS is_assets_in
           ,nvl(t_deposit.assets_in_balance,0)          AS assets_in_balance
           ,nvl(t_deposit.assets_in_cnt,0)              AS assets_in_cnt
           ,nvl(t_deposit.assets_in_total_balance,0)    AS assets_in_total_balance
    FROM
    (
    	SELECT  appsflyer_id
    	       ,install_date                      AS af_install_date
    	       ,min_by(country_code,install_time) AS af_install_country
    	       ,min_by(campaign_id,install_time)  AS af_install_campainid
    	       ,min_by(partner,install_time)      AS af_install_partner
    	       ,min_by(media_source,install_time) AS af_install_mediasource
    	FROM tmp_dwd_sa_appsflyer_in_app_events_report_all
    	WHERE event_name = 'install'
    	GROUP BY  appsflyer_id
    	         ,install_date
    ) t_install
    LEFT JOIN t_event
    ON t_install.appsflyer_id = t_event.appsflyer_id AND t_install.af_install_date = t_event.af_install_date
    LEFT JOIN {dws}.{dws_sas_pty_user_info_df} info
    ON t_event.member_id = info.member_id
    LEFT JOIN {dws}.{dws_sas_pub_user_first_data_df} first
    ON t_event.member_id = first.member_id
    LEFT JOIN t_deposit
    ON t_event.member_id = t_deposit.member_id
    """
    insert_sql = f"""
    insert overwrite table {ads}.{t_target}
    SELECT
        '{start_date}' as init_date
       ,appsflyer_id
       ,member_id
       ,hs_no
       ,account_owner_id
       ,user_name
       ,af_install_date
       ,af_install_country
       ,af_install_campainid
       ,af_install_partner
       ,af_install_mediasource
       ,af_reg_date
       ,is_af_reg
       ,af_reg_campainid
       ,af_reg_partner
       ,af_reg_mediasource
       ,af_first_login_date
       ,is_af_login
       ,af_first_open_date
       ,is_af_open
       ,af_open_campainid
       ,af_open_partner
       ,af_open_mediasource
       ,af_open_date_sa
       ,af_open_campainid_sa
       ,af_open_partner_sa
       ,af_open_mediasource_sa
       ,af_open_date_us
       ,af_open_campainid_us
       ,af_open_partner_us
       ,af_open_mediasource_us
       ,af_deposit_date
       ,is_af_first_deposit
       ,af_deposit_campainid
       ,af_deposit_partner
       ,af_deposit_mediasource
       ,af_deposit_amount
       ,af_deposit_cnt
       ,af_total_deposit_amount
       ,af_transfer_date
       ,is_af_first_transfer
       ,af_transfer_campainid
       ,af_transfer_partner
       ,af_transfer_mediasource
       ,af_transfer_amount
       ,af_transfer_cnt
       ,af_total_transfer_amount
       ,af_assets_in_date
       ,is_af_first_assets_in
       ,af_assets_in_campainid
       ,af_assets_in_partner
       ,af_assets_in_mediasource
       ,af_assets_in_amount
       ,af_assets_in_cnt
       ,af_total_assets_in_amount
       ,attribution_channel
       ,reg_date
       ,is_reg
       ,reg_channel
       ,reg_attribution_channel
       ,login_date
       ,is_login
       ,open_date
       ,is_open
       ,open_channel
       ,open_attribution_channel
       ,deposit_channel
       ,deposit_attribution_channel
       ,deposit_date
       ,is_deposit
       ,deposit_balance
       ,deposit_cnt
       ,deposit_total_balance
       ,transfer_date
       ,is_transfer
       ,transfer_cnt
       ,transfer_balance
       ,total_transfer_balance
       ,assets_in_date
       ,is_assets_in
       ,assets_in_balance
       ,assets_in_cnt
       ,assets_in_total_balance
        ,'system'   as created_by
        ,'system'   as updated_by
        ,now()      as created_time
        ,now()      as updated_time
    FROM t_all_user
    """
####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    #创建临时表
    spark.sql(sql_dwd_sa_appsflyer_in_app_events_report_di).createOrReplaceTempView("tmp_dwd_sa_appsflyer_in_app_events_report_all")
    spark.sql(sql_af_event).createOrReplaceTempView("t_event")
    spark.sql(sql_deposit).createOrReplaceTempView("t_deposit")
    spark.sql(sql_all_user).createOrReplaceTempView("t_all_user")
    #插入数据
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
