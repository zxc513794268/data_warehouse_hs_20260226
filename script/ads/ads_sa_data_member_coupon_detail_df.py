#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_data_member_coupon_detail_df.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : sahm data看板-卡卷活动数据
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : junpeng.quan
# Create Date           : 2024-04-22
# Data Source           :
# Log                   :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    spark = SparkSession.builder.appName(
        "ads_sa_data_member_coupon_detail_df").enableHiveSupport().getOrCreate()


    dwd = 'sahm_dwd'
    dim = 'sahm_dim'
    ads = 'sahm_ads'
    ads_sa_data_member_coupon_detail_df = 'ads_sa_data_member_coupon_detail_df'
    dwd_mkt_member_coupon_df = 'dwd_mkt_member_coupon_df'
    dwd_mkt_mission_set_df = 'dwd_mkt_mission_set_df'
    dwd_mkt_stock_card_df = 'dwd_mkt_stock_card_df'
    dwd_mkt_coupon_template_df = 'dwd_mkt_coupon_template_df'
    dwd_sa_mkt_coupon_field_i18n_df = 'dwd_sa_mkt_coupon_field_i18n_df'

    insert_sql = f"""
    INSERT OVERWRITE TABLE {ads}.{ads_sa_data_member_coupon_detail_df}
    SELECT  mc.id
           ,mc.exchange_type
           ,mc.member_id
           ,mc.hs_no
           ,mc.coupon_template_id
           ,mc.market_type
           ,mc.coupon_type
           ,mc.effective_way
           ,mc.status
           ,mc.begin_time
           ,mc.end_time
           ,mc.activated
           ,mc.activated_time
           ,mc.delay_days
           ,mc.source_type
           ,mc.source_id
           ,mc.activity_id
           ,mc.mission_set_id
           ,mc.mission_set_expired
           ,mc.exchanged_time
           ,mc.credited
           ,mc.arrival_time
           ,mc.remark
           ,mc.exchange_stock_code
           ,i.field_value                     AS coupon_template_name                                        
           ,ms.name                           AS mission_set_name
           ,sc.stock_num
           ,'system'                          AS created_by
           ,'system'                          AS updated_by
           ,mc.created_time                   AS created_time
           ,current_timestamp()               AS updated_time
    FROM
    (
        SELECT   id
                ,exchange_type
                ,member_id
                ,hs_no
                ,coupon_template_id
                ,market_type
                ,coupon_type
                ,effective_way
                ,status
                ,begin_time
                ,end_time
                ,activated
                ,activated_time
                ,delay_days
                ,source_type
                ,source_id
                ,activity_id
                ,mission_set_id
                ,mission_set_expired
                ,exchanged_time
                ,credited
                ,arrival_time
                ,remark
                ,exchange_stock_code
                ,created_time
        FROM {dwd}.{dwd_mkt_member_coupon_df}
        WHERE status <> 0
    ) mc
    LEFT JOIN
    ( -- 卡卷信息 
        SELECT  id
               ,name_i18n
        FROM {dwd}.{dwd_mkt_coupon_template_df}
        WHERE deleted = 0 
    ) ct
    ON mc.coupon_template_id = ct.id
    LEFT JOIN 
    (
        SELECT biz_id
             , field_code
             , field_value
        FROM {dwd}.{dwd_sa_mkt_coupon_field_i18n_df}
        WHERE deleted = 0
          AND locale = 'en-US'
    ) i 
    ON ct.id = i.biz_id and ct.name_i18n = i.field_code
    LEFT JOIN
    ( -- 任务集信息 
        SELECT  id
               ,name
        FROM {dwd}.{dwd_mkt_mission_set_df}
        WHERE is_deleted = 0 
    ) ms
    ON mc.mission_set_id = ms.id
    LEFT JOIN
    ( -- 股票卡信息 
        SELECT  coupon_template_id
               ,stock_num
        FROM {dwd}.{dwd_mkt_stock_card_df}
        WHERE deleted = 0 
    ) sc
    ON mc.coupon_template_id = sc.coupon_template_id"""



    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
