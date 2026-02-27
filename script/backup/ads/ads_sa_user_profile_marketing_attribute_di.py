#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_user_profile_marketing_attribute_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : sahm用户标签体系建设-营销主题数据
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : junpeng.quan
# Create Date           : 2024-06-07
# Data Source           :
# Log                   :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = sys.argv[1]

    dwd = 'sahm_dwd'
    dim = 'sahm_dim'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    ads_sa_user_profile_marketing_attribute_di = 'ads_sa_user_profile_marketing_attribute_di'
    dws_sas_pub_user_first_data_df = 'dws_sas_pub_user_first_data_df'
    dwd_mkt_member_coupon_df = 'dwd_mkt_member_coupon_df'
    dwd_sa_mkt_call_task_item_info_df = 'dwd_sa_mkt_call_task_item_info_df'
    dwd_sa_trd_mall_order_df = 'dwd_sa_trd_mall_order_df'
    dwd_sa_trd_mall_member_sub_df = 'dwd_sa_trd_mall_member_sub_df'
    ads_sa_data_member_invited_activity_data_df = "ads_sa_data_member_invited_activity_data_df"

    spark = SparkSession.builder.appName(ads_sa_user_profile_marketing_attribute_di).enableHiveSupport().getOrCreate()

    # 用户首次行为数据
    tmp_user_first_data = f"""
    SELECT  member_id
           ,hs_no
           ,client_id
           ,account_owner_id
           ,date_format(assets_in_time, 'yyyy-MM-dd HH:mm:ss') as assets_in_time
           ,account_date_us
           ,account_date_sa
    FROM {dws}.{dws_sas_pub_user_first_data_df};
    """

    # 邀请人数据
    # tmp_inviter_data = f"""
    # SELECT  mit.inviter_member_id
    #        ,MAX(if(mit.invited_node = 1,1,0))                                                          AS is_invite_signup -- 邀请注册
    #        ,MAX(if(mit.invited_node = 2,1,0))                                                          AS is_invite_account_opening -- 邀请开户
    #        ,MAX(if(mit.invited_node = 3,1,0))                                                          AS is_invite_deposit -- 邀请入金
    #        ,COUNT(distinct mit.member_id)                                                              AS total_number_of_invitees -- 累计邀请人人数
    #        ,COUNT(distinct if(mit.invited_node = 1,mit.member_id,null))                                AS total_number_of_invited_signups -- 累计邀请注册人数
    #        ,COUNT(distinct if(mit.invited_node = 2,mit.member_id,null))                                AS total_number_of_invited_account_openings -- 累计邀请开户人数
    #        ,COUNT(distinct if(mit.invited_node = 3,mit.member_id,null))                                AS total_number_of_invited_deposits -- 累计邀请入金人数
    #        ,COUNT(distinct if(mit.invited_node = 3 AND mitl.member_id is not null,mit.member_id,null)) AS total_number_of_invited_deposits_standard -- 累计入金达标人数
    #        ,COUNT(distinct if(mit.invited_node = 2 AND uft.account_date_us <= '{execution_date}',mit.member_id,null))           AS total_invite_us_stock_account_openings -- 邀请美股开户人数
    #        ,COUNT(distinct if(mit.invited_node = 2 AND uft.account_date_sa <= '{execution_date}',mit.member_id,null))           AS total_invite_saudi_stock_account_openings -- 邀请沙股开户人数
    # FROM {dwd}.{dwd_sa_mkt_member_invitation_df} mit
    # LEFT JOIN
    # ( -- 入金达标用户
    #     SELECT  member_id
    #     FROM {dwd}.{dwd_sa_mkt_member_invite_task_log_di}
    #     WHERE ds <= '{execution_date}'
    #     AND status = 1
    #     AND task_type = 3
    #     GROUP BY  member_id
    # ) mitl
    # ON mit.member_id = mitl.member_id
    # LEFT JOIN tmp_user_first_data uft
    # ON mit.member_id = uft.member_id
    # WHERE date_format(created_time, 'yyyy-MM-dd') <= '{execution_date}'
    # AND mit.deleted = 0
    # GROUP BY  mit.inviter_member_id;
    # """

    tmp_inviter_data = f"""
    SELECT  mic.inviter_member_id
           ,MAX(if(mic.invited_node = 1,1,0))                                                                         AS is_invite_signup
           ,MAX(if(mic.invited_node = 2,1,0))                                                                         AS is_invite_account_opening
           ,MAX(if(mic.invited_node = 3,1,0))                                                                         AS is_invite_deposit
           ,COUNT(distinct mic.member_id)                                                                             AS total_number_of_invitees
           ,COUNT(distinct if(mic.invited_node = 1,mic.member_id,null))                                               AS total_number_of_invited_signups
           ,COUNT(distinct if(mic.invited_node = 2,mic.member_id,null))                                               AS total_number_of_invited_account_openings
           ,COUNT(distinct if(mic.invited_node = 3,mic.member_id,null))                                               AS total_number_of_invited_deposits
           ,COUNT(distinct if(mic.invited_node = 4,mic.member_id,null))                                               AS total_number_of_invited_deposits_standard
           ,COUNT(distinct if(mic.invited_node = 2 AND uft.account_date_us <= '{execution_date}',mic.member_id,null)) AS total_invite_us_stock_account_openings -- 邀请美股开户人数 
           ,COUNT(distinct if(mic.invited_node = 2 AND uft.account_date_sa <= '{execution_date}',mic.member_id,null)) AS total_invite_saudi_stock_account_openings -- 邀请沙股开户人数 
    FROM {ads}.{ads_sa_data_member_invited_activity_data_df} mic
    LEFT JOIN tmp_user_first_data uft
    ON mic.member_id = uft.member_id
    WHERE mic.init_date <= '{execution_date}'
    GROUP BY  inviter_member_id;
    """

    # 受邀人数据
    # tmp_invited_data = f"""
    # SELECT  member_id
    #        ,MAX(if(invited_node = 1,1,0))               AS is_invited_signup -- 受邀注册
    #        ,MIN(if(invited_node = 1,created_time,null)) AS invited_signup_time -- 受邀注册时间
    #        ,MAX(if(invited_node = 2,1,0))               AS is_invited_account_opening -- 受邀开户
    #        ,MIN(if(invited_node = 2,created_time,null)) AS invited_account_opening_time -- 受邀开户时间
    #        ,MAX(if(invited_node = 3,1,0))               AS is_invited_deposit -- 受邀入金
    #        ,MIN(if(invited_node = 3,created_time,null)) AS invited_deposit_time -- 受邀入金时间
    # FROM {dwd}.{dwd_sa_mkt_member_invitation_df}
    # WHERE date_format(created_time, 'yyyy-MM-dd') <= '{execution_date}'
    # AND deleted = 0
    # GROUP BY  member_id;
    # """

    tmp_invited_data = f"""
    SELECT  member_id
           ,MAX(if(invited_node = 1,1,0))            AS is_invited_signup -- 受邀注册 
           ,MIN(if(invited_node = 1,init_date,null)) AS invited_signup_time -- 受邀注册时间 
           ,MAX(if(invited_node = 2,1,0))            AS is_invited_account_opening -- 受邀开户 
           ,MIN(if(invited_node = 2,init_date,null)) AS invited_account_opening_time -- 受邀开户时间 
           ,MAX(if(invited_node = 3,1,0))            AS is_invited_deposit -- 受邀入金 
           ,MIN(if(invited_node = 3,init_date,null)) AS invited_deposit_time -- 受邀入金时间 
    FROM {ads}.{ads_sa_data_member_invited_activity_data_df}
    WHERE init_date <= '{execution_date}'
    GROUP BY  member_id;
    """

    # 卡卷相关数据
    tmp_coupon_data = f"""
    SELECT  member_id
           ,MAX(if(coupon_type = 3,1,0))                                                             AS is_stock_card_issued
           ,SUM(if(coupon_type = 3,1,0))                                                             AS number_of_stock_cards_issued
           ,SUM(if(coupon_type = 3 AND activated_time is not null,1,0))                              AS number_of_stock_cards_activated
           ,SUM(if(coupon_type = 3 AND exchanged_time is not null,1,0))                              AS number_of_stock_cards_redeemed
           ,SUM(if(coupon_type = 3 AND date_format(end_time,'yyyy-MM-dd') < '{execution_date}',1,0)) AS number_of_stock_cards_expired
           ,MAX(if(coupon_type = 2,1,0))                                                             AS is_market_quotation_card_issued
           ,SUM(if(coupon_type = 2,1,0))                                                             AS number_of_market_quotation_cards_issued
           ,SUM(if(coupon_type = 2 AND activated_time is not null,1,0))                              AS number_of_market_quotation_cards_activated
           ,SUM(if(coupon_type = 2 AND exchanged_time is not null,1,0))                              AS number_of_market_quotation_cards_redeemed
           ,SUM(if(coupon_type = 2 AND date_format(end_time,'yyyy-MM-dd') < '{execution_date}',1,0)) AS number_of_market_quotation_cards_expired
           ,MAX(if(coupon_type = 1,1,0))                                                             AS is_commission_card_issued
           ,SUM(if(coupon_type = 1,1,0))                                                             AS number_of_commission_cards_issued
           ,SUM(if(coupon_type = 1 AND activated_time is not null,1,0))                              AS number_of_commission_cards_activated
           ,SUM(if(coupon_type = 1 AND exchanged_time is not null,1,0))                              AS number_of_commission_cards_redeemed
           ,SUM(if(coupon_type = 1 AND date_format(end_time,'yyyy-MM-dd') < '{execution_date}',1,0)) AS number_of_commission_cards_expired
    FROM {dwd}.{dwd_mkt_member_coupon_df}
    WHERE date_format(created_time, 'yyyy-MM-dd') <= '{execution_date}'
    AND status <> 0
    GROUP BY  member_id;
    """

    # 电话营销数据
    tmp_call_marketing_data = f"""
    SELECT  member_id
           ,date_format(MIN(created_time), 'yyyy-MM-dd HH:mm:ss') AS first_tele_sales_time
    FROM {dwd}.{dwd_sa_mkt_call_task_item_info_df}
    WHERE date_format(created_time, 'yyyy-MM-dd') <= '{execution_date}'
    AND call_status = 3 -- 已完成外呼任务 
    GROUP BY  member_id;
    """

    # 行情订阅数据
    tmp_hq_subscribe_data = f"""
    SELECT  mo.member_id
           ,COUNT(1)                                                          AS purchase_cnt
           ,date_format(MIN(mo.order_delivery_time), 'yyyy-MM-dd HH:mm:ss')   AS first_purchase_time
           ,date_format(MIN(if(mo.member_sub_id is not null,mo.order_delivery_time,null)), 'yyyy-MM-dd HH:mm:ss') AS first_renewal_purchase_time
           ,MAX(if(mo.member_sub_id is not null,1,0))                         AS is_renewed_market_quotation
    FROM {dwd}.{dwd_sa_trd_mall_order_df} mo
    WHERE date_format(mo.created_time, 'yyyy-MM-dd') <= '{execution_date}'
    AND mo.mall_type = 1 -- 行情商城 
    AND mo.order_status = 120 -- 已完成 
    AND mo.deleted = 0
    GROUP BY  mo.member_id;
    """

    tmp_hq_auto_subscribe_data = f"""
    SELECT  member_id
           ,MAX(if(status = 1,1,0)) AS is_auto_renewed_market_quotation
           ,'月度'                    AS market_quotation_payment_cycle
    FROM {dwd}.{dwd_sa_trd_mall_member_sub_df}
    WHERE date_format(created_time, 'yyyy-MM-dd') <= '{execution_date}'
    AND mall_type = 1
    GROUP BY  member_id;
    """
    # 当前是否有行情权限
    tmp_hq_permission_available = f"""
    select member_id
     , max(if(permission == 1, 1, 0))  as is_having_sa_nasdapbasic      --当前是否有美股NasdaqBasic行情
     , max(if(permission == 2, 1, 0))  as is_having_us_nationalbbo      --当前是否有美股NationalBBO行情
     , max(if(permission == 3, 1, 0))  as is_having_us_nyse_arcabook    --当前是否有美股NYSEArcabook行情
     , max(if(permission == 4, 1, 0))  as is_having_us_nasdaq_totalview --当前是否有美股NASDAQTotalView行情
     , max(if(permission == 5, 1, 0))  as is_having_sa_bestprice        --当前是否有沙股BestPrice行情
     , max(if(permission == 6, 1, 0))  as is_having_sa_marketdepth      --当前是否有沙股MarketDepth行情
     , max(if(permission == 7, 1, 0))  as is_having_sa_premium          --当前是否有沙股Premium行情
     , max(if(permission == 11, 1, 0)) as is_having_us_option           --当前是否有美股USOption行情
FROM sahm_dwd.dwd_sas_agt_member_hq_permission_df t
where end_date >= '{execution_date}'
  and status = 1
group by member_id;
    """
    # 是否买过行情权限
    tmp_hq_permission_buy = f"""
    select member_id
     , max(if(permission == 1, 1, 0))  as is_buy_sa_nasdapbasic      --是否买过美股NasdaqBasic行情
     , max(if(permission == 2, 1, 0))  as is_buy_us_nationalbbo      --是否买过美股NationalBBO行情
     , max(if(permission == 3, 1, 0))  as is_buy_us_nyse_arcabook    --是否买过美股NYSEArcabook行情
     , max(if(permission == 4, 1, 0))  as is_buy_us_nasdaq_totalview --是否买过美股NASDAQTotalView行情
     , max(if(permission == 5, 1, 0))  as is_buy_sa_bestprice        --是否买过沙股BestPrice行情
     , max(if(permission == 6, 1, 0))  as is_buy_sa_marketdepth      --是否买过沙股MarketDepth行情
     , max(if(permission == 7, 1, 0))  as is_buy_sa_premium          --是否买过沙股Premium行情
     , max(if(permission == 11, 1, 0)) as is_buy_us_option           --是否买过美股USOption行情
FROM sahm_dwd.dwd_sas_trd_member_hq_permission_log_di t
group by member_id;
    """

    # 写入最终结果
    insert_sql = f"""
    INSERT OVERWRITE TABLE {ads}.{ads_sa_user_profile_marketing_attribute_di} PARTITION(ds)
    SELECT  '{execution_date}'                                                                                                  AS init_date
           ,uf.member_id
           ,uf.hs_no
           ,uf.client_id
           ,uf.account_owner_id
           ,if(mi1.inviter_member_id is not null,1,0)                                                                           AS is_inviter
           ,coalesce(mi1.is_invite_signup,0)                                                                                    AS is_invite_signup
           ,coalesce(mi1.is_invite_account_opening,0)                                                                           AS is_invite_account_opening
           ,coalesce(mi1.is_invite_deposit,0)                                                                                   AS is_invite_deposit
           ,coalesce(mi1.total_number_of_invitees,0)                                                                            AS total_number_of_invitees
           ,coalesce(mi1.total_number_of_invited_signups,0)                                                                     AS total_number_of_invited_signups
           ,coalesce(mi1.total_number_of_invited_account_openings,0)                                                            AS total_number_of_invited_account_openings
           ,coalesce(mi1.total_number_of_invited_deposits,0)                                                                    AS total_number_of_invited_deposits
           ,if(mi2.member_id is not null,1,0)                                                                                   AS is_invitee
           ,coalesce(mi2.is_invited_signup,0)                                                                                   AS is_invited_signup
           ,mi2.invited_signup_time
           ,coalesce(mi2.is_invited_account_opening,0)                                                                          AS is_invited_account_opening
           ,mi2.invited_account_opening_time
           ,coalesce(mi2.is_invited_deposit,0)                                                                                  AS is_invited_deposit
           ,mi2.invited_deposit_time
           ,if(mi1.inviter_member_id is not null AND mi2.member_id is not null,1,0)                                             AS is_2rd_level_inviter
           ,if(mi1.is_invite_signup = 1 AND mi2.member_id is not null,1,0)                                                      AS is_2rd_level_invite_signup
           ,if(mi1.is_invite_account_opening = 1 AND mi2.member_id is not null,1,0)                                             AS is_2rd_level_invite_account_opening
           ,if(mi1.is_invite_deposit = 1 AND mi2.member_id is not null,1,0)                                                     AS is_2rd_level_invite_deposit
           ,if(mi1.inviter_member_id is not null AND mi2.member_id is not null,mi1.total_number_of_invited_signups,0)           AS number_of_2rd_level_invite_signups
           ,if(mi1.inviter_member_id is not null AND mi2.member_id is not null,mi1.total_number_of_invited_account_openings,0)  AS number_of_2rd_level_invite_account_openings
           ,if(mi1.inviter_member_id is not null AND mi2.member_id is not null,mi1.total_number_of_invited_deposits,0)          AS number_of_2rd_level_invite_deposits
           ,if(mi1.inviter_member_id is not null AND mi2.member_id is not null,mi1.total_number_of_invited_deposits_standard,0) AS number_of_2rd_level_invite_qualified_deposit
           ,if(mi1.inviter_member_id is not null AND mi2.member_id is not null,mi1.total_invite_us_stock_account_openings,0)    AS number_of_2rd_level_invite_us_account_open
           ,if(mi1.inviter_member_id is not null AND mi2.member_id is not null,mi1.total_invite_saudi_stock_account_openings,0) AS number_of_2rd_level_invite_sa_account_open
           ,if(mc.is_stock_card_issued = 1,1,0)                                                                                 AS is_stock_card_issued
           ,coalesce(mc.number_of_stock_cards_issued,0)                                                                         AS number_of_stock_cards_issued
           ,coalesce(mc.number_of_stock_cards_activated,0)                                                                      AS number_of_stock_cards_activated
           ,coalesce(mc.number_of_stock_cards_redeemed,0)                                                                       AS number_of_stock_cards_redeemed
           ,coalesce(mc.number_of_stock_cards_expired,0)                                                                        AS number_of_stock_cards_expired
           ,if(mc.is_market_quotation_card_issued = 1,1,0)                                                                      AS is_market_quotation_card_issued
           ,coalesce(mc.number_of_market_quotation_cards_issued,0)                                                              AS number_of_market_quotation_cards_issued
           ,coalesce(mc.number_of_market_quotation_cards_activated,0)                                                           AS number_of_market_quotation_cards_activated
           ,coalesce(mc.number_of_market_quotation_cards_redeemed,0)                                                            AS number_of_market_quotation_cards_redeemed
           ,coalesce(mc.number_of_market_quotation_cards_expired,0)                                                             AS number_of_market_quotation_cards_expired
           ,if(mc.is_commission_card_issued = 1,1,0)                                                                            AS is_commission_card_issued
           ,coalesce(mc.number_of_commission_cards_issued,0)                                                                    AS number_of_commission_cards_issued
           ,coalesce(mc.number_of_commission_cards_activated,0)                                                                 AS number_of_commission_cards_activated
           ,coalesce(mc.number_of_commission_cards_redeemed,0)                                                                  AS number_of_commission_cards_redeemed
           ,coalesce(mc.number_of_commission_cards_expired,0)                                                                   AS number_of_commission_cards_expired
           ,if(ctii.member_id is not null,1,0)                                                                                  AS is_tele_answer
           ,ctii.first_tele_sales_time                                                                                          AS first_tele_answer_time
           ,round((unix_timestamp(uf.assets_in_time) - unix_timestamp(ctii.first_tele_sales_time)) / 60,2)                      AS first_tele_answer_to_first_deposit_time_interval
           ,if(mms.member_id is not null,1,0)                                                                                   AS is_purchased_market_quotation
           ,if(mms.purchase_cnt > 0,1,0)                                                                                        AS is_first_time_purchase_market_quotation
           ,mms.first_purchase_time                                                                                             AS first_market_quotation_purchase_time
           ,round((unix_timestamp(mms.first_renewal_purchase_time) - unix_timestamp(mms.first_purchase_time)) / 60,2)           AS first_renewal_to_first_purchase_time_interval
           ,if(has.member_id is not null,1,0)                                                                                   AS is_renewed_market_quotation
           ,coalesce(has.is_auto_renewed_market_quotation,0)                                                                   AS is_auto_renewed_market_quotation
           ,has.market_quotation_payment_cycle
           ,coalesce(hqa.is_having_sa_nasdapbasic,0) as is_having_sa_nasdapbasic
           ,coalesce(hqa.is_having_us_nationalbbo,0) as is_having_us_nationalbbo
           ,coalesce(hqa.is_having_us_nyse_arcabook,0) as is_having_us_nyse_arcabook
           ,coalesce(hqa.is_having_us_nasdaq_totalview,0) as is_having_us_nasdaq_totalview
           ,coalesce(hqa.is_having_sa_bestprice,0) as is_having_sa_bestprice
           ,coalesce(hqa.is_having_sa_marketdepth,0) as is_having_sa_marketdepth
           ,coalesce(hqa.is_having_sa_premium,0) as is_having_sa_premium
           ,coalesce(hqa.is_having_us_option,0) as is_having_us_option
           ,coalesce(hqb.is_buy_sa_nasdapbasic,0) as is_buy_sa_nasdapbasic
           ,coalesce(hqb.is_buy_us_nationalbbo,0) as is_buy_us_nationalbbo
           ,coalesce(hqb.is_buy_us_nyse_arcabook,0) as is_buy_us_nyse_arcabook
           ,coalesce(hqb.is_buy_us_nasdaq_totalview,0) as is_buy_us_nasdaq_totalview
           ,coalesce(hqb.is_buy_sa_bestprice,0) as is_buy_sa_bestprice
           ,coalesce(hqb.is_buy_sa_marketdepth,0) as is_buy_sa_marketdepth
           ,coalesce(hqb.is_buy_sa_premium,0) as is_buy_sa_premium
           ,coalesce(hqb.is_buy_us_option,0) as is_buy_us_option
           ,'system'                                                                                                            AS created_by
           ,'system'                                                                                                            AS updated_by
           ,current_timestamp()                                                                                                 AS created_time
           ,current_timestamp()                                                                                                 AS updated_time
           ,'{execution_date}'                                                                                                  AS ds
    FROM tmp_user_first_data uf
    LEFT JOIN tmp_inviter_data mi1
    ON uf.member_id = mi1.inviter_member_id
    LEFT JOIN tmp_invited_data mi2
    ON uf.member_id = mi2.member_id
    LEFT JOIN tmp_coupon_data mc
    ON uf.member_id = mc.member_id
    LEFT JOIN tmp_call_marketing_data ctii
    ON uf.member_id = ctii.member_id
    LEFT JOIN tmp_hq_subscribe_data mms
    ON uf.member_id = mms.member_id
    LEFT JOIN tmp_hq_auto_subscribe_data has
    ON uf.member_id = has.member_id
    left join tmp_hq_permission_available hqa -- hq avaliable
    on uf.member_id = hqa.member_id
    left join tmp_hq_permission_buy hqb -- hq buy
    on uf.member_id = hqb.member_id
    WHERE mi1.inviter_member_id is not null
    or mi2.member_id is not null
    or mc.member_id is not null
    or ctii.member_id is not null
    or mms.member_id is not null
    or has.member_id is not null
    or hqa.member_id is not null
    or hqb.member_id is not null
    ;
    """

    spark.sql(tmp_user_first_data).createOrReplaceTempView('tmp_user_first_data')
    spark.sql(tmp_inviter_data).createOrReplaceTempView('tmp_inviter_data')
    spark.sql(tmp_invited_data).createOrReplaceTempView('tmp_invited_data')
    spark.sql(tmp_coupon_data).createOrReplaceTempView('tmp_coupon_data')
    spark.sql(tmp_call_marketing_data).createOrReplaceTempView('tmp_call_marketing_data')
    spark.sql(tmp_hq_subscribe_data).createOrReplaceTempView('tmp_hq_subscribe_data')
    spark.sql(tmp_hq_auto_subscribe_data).createOrReplaceTempView('tmp_hq_auto_subscribe_data')
    spark.sql(tmp_hq_permission_available).createOrReplaceTempView('tmp_hq_permission_available')
    spark.sql(tmp_hq_permission_buy).createOrReplaceTempView('tmp_hq_permission_buy')

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
