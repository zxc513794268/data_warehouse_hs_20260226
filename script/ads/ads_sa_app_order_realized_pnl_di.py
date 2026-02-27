#!/usr/bin/python
# -*- coding: utf-8 -*-
## **************************************************************************
# ** Program Name          : ads_sa_app_order_realized_pnl_di.py
# ** Program Version       : V1.0.0
# ** Function Description  : ads层开发脚本
# ** Business Description  : 订单已实现盈亏金额表
# ** Parameter Description : 只统计交易类型(不包含期权行权指派数据订单)且订单状态已结束的订单盈亏
# ** Execution Frequency   : day
# ** Author                : @Byron
# ** Create Date           : 2025-03-11
# ** Data Source           :
# ** Log                   :
## **************************************************************************
from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_app_order_realized_pnl_di").enableHiveSupport().getOrCreate()
    ####====================================================================== Parameter ===================================================================================================####
    # User-defined  variable
    in_date = sys.argv[1]
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'

    ads_sa_app_order_realized_pnl_di = 'ads_sa_app_order_realized_pnl_di'

    dws_sas_ast_trade_cost_detail_di = 'dws_sas_ast_trade_cost_detail_di'

    dwd_sas_trd_stock_trade_order_df = 'dwd_sas_trd_stock_trade_order_df'

    dim_sa_pub_stock_basic_inf_df = 'dim_sa_pub_stock_basic_inf_df'

    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'
    # 前一个沙股交易日
    last_trade_date = spark.sql(
        f"""select max(trade_date) as last_trade_date from {dim}.{dim_sa_pub_trade_date_df} where trade_date< '{in_date}' and sa_trade_status <> '0'""").select(
        "last_trade_date").rdd.max()[0]
    last_trade_date_us = spark.sql(
        f"""select max(trade_date) as last_trade_date_us from {dim}.{dim_sa_pub_trade_date_df} where trade_date< '{in_date}' and us_trade_status <> '0'""").select(
        "last_trade_date_us").rdd.max()[0]
    print("last_trade_date日期:" + str(last_trade_date))
    if len(sys.argv) > 2:
        start_date=last_trade_date_us
        end_date = str(sys.argv[2])
    else:
        end_date=in_date
        if last_trade_date <= last_trade_date_us:
            start_date = last_trade_date
        else:
            start_date = last_trade_date_us
    print(f"上一沙股交易日last_trade_date:{last_trade_date},上一美股交易日last_trade_date_us:{last_trade_date_us}")

    print("跑数区间 FROM" + f"start_date:{start_date}" + f"  To endDate:{end_date}")
    ####=========================================================================SQL======================================================================================================####
    # 美股无跨日单,汇总当天结束的订单盈亏数据,出现穿仓的订单只记录平仓部分的盈亏数据
    ads_sa_app_order_realized_pnl_di_us = f"""
    SELECT
         all_tb.ds              as ds
        ,max(t.ds)              as max_ds
        ,t.account_owner_id
        ,t.client_id
        ,t.member_id
        ,t.hs_no
        ,t.asset_account_id
        ,t.fund_account
        ,t.order_id
        ,'P'                    as exchange_type
        ,'USD'                  as money_type
        ,2                      as order_status
        ,max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end) as include_close
        ,max(t.is_wearing)      as is_wearing
        ,max(t.entrust_bs)      as entrust_bs
        ,min(t.trade_date)      as st_trade_date
        ,max(t.trade_date)      as ed_trade_date
        ,max(t.stock_code)      as stock_code
        ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then 
            sum(case when t.bfo_current_share*t.add_share<0 then t.add_share else 0 end) 
            else sum(t.add_share) end as quantity
        ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then 
            sum(case when t.bfo_current_share*t.add_share<0 then t.amount else 0 end) 
            else sum(t.amount) end as amount
        --  委托单费用这里的处理意义不大，有穿仓的订单的总的委托单费用数据无参考意义
        ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then
            sum(case when t.bfo_current_share*t.add_share<0 then t.entrust_fee else 0 end)
            else sum(t.entrust_fee) end as order_fee
        ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then
            sum(case when t.bfo_current_share*t.add_share<0 then t.proceeds else 0 end)
            else sum(t.proceeds) end as proceeds
        ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then
            sum(case when t.bfo_current_share*t.add_share<0 then t.cost_change else 0 end) 
            else sum(t.cost_change) end  as cost_change
        ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then
            sum(case when t.bfo_current_share*t.add_share<0 then t.realized_pnl else 0 end)
            else sum(t.realized_pnl) end as realized_pnl
    FROM (-- 同一美股订单交易会落表在不同营业日,每次跑数只统计最新营业日数据,原有数据清除
            select  FROM_UNIXTIME(UNIX_TIMESTAMP(cast (trade_date as string), 'yyyyMMdd'), 'yyyy-MM-dd') as ds
                ,trade_date
                ,asset_account_id
                ,order_id
            from {dws}.{dws_sas_ast_trade_cost_detail_di}
            WHERE ds >= date_sub('{start_date}',20)
            AND ds <= date_add('{end_date}',10)
            and trade_date>=replace('{start_date}','-','')
            and trade_date<=replace('{end_date}','-','')
            AND exchange_type='P'
            AND assignment_type=0 -- 过滤非期权行权指派类数据
            AND order_status<>0
            group by trade_date,asset_account_id,order_id
    ) all_tb
    join 
    (
        SELECT 
            init_date,
            id,
            account_owner_id,
            client_id,
            member_id,
            hs_no,
            asset_account_id,
            fund_account,
            exchange_type,
            money_type,
            order_id,
            order_status,
            from_source_id,
            from_source_sub_id,
            sequence_no,
            entrust_bs,
            entrust_type,
            entrust_way,
            from_source_type,
            data_type,
            assignment_type,
            flag_bit,
            transfer_biz_type,
            balance_log_date,
            trade_date,
            trade_time,
            stock_code,
            is_first_open,
            is_wearing,
            operate_type,
            add_share,
            price,
            bfo_current_share,
            bfo_avg_cost_price,
            bfo_avg_cost_price_with_fee,
            end_current_share,
            end_avg_cost_price,
            end_avg_cost_price_with_fee,
            last_end_price_with_fee,
            entrust_fee,
            fee,
            amount,
            proceeds,
            cost_change,
            current_cost,
            realized_pnl,
            up_order_id,
            status,
            features,
            contract_size,
            fix_amount,
            entrust_full_qty,
            last_send_time,
            created_time,
            updated_time,
            ds
        FROM {dws}.{dws_sas_ast_trade_cost_detail_di}
        WHERE ds >= date_sub('{start_date}',20)
        AND ds <= date_add('{end_date}',10)
        AND assignment_type=0
        AND exchange_type='P'
    ) t
    on all_tb.trade_date=t.trade_date and all_tb.asset_account_id=t.asset_account_id and all_tb.order_id=t.order_id
    group by all_tb.ds,t.account_owner_id,t.client_id,t.member_id,t.hs_no,t.asset_account_id,t.fund_account,t.order_id
    """

    # 沙股存在跨日单,汇总当天结束的订单盈亏数据需判断是否需要回查订单历史成交
    ads_sa_app_order_realized_pnl_di_sa = f"""
    SELECT  t.account_owner_id
           ,t.client_id
           ,t.member_id
           ,t.hs_no
           ,t.asset_account_id
           ,t.fund_account
           ,t.exchange_type
           ,t.money_type
           ,t.order_id
           ,t.order_status
           ,t.include_close
           ,CASE WHEN t1.id is not null THEN t2.is_wearing  ELSE t.is_wearing END       AS is_wearing
           ,CASE WHEN t1.id is not null THEN t2.entrust_bs  ELSE t.entrust_bs END       AS entrust_bs
           ,CASE WHEN t1.id is not null THEN t2.st_trade_date  ELSE t.st_trade_date END AS st_trade_date
           ,CASE WHEN t1.id is not null THEN t2.ed_trade_date  ELSE t.ed_trade_date END AS ed_trade_date
           ,CASE WHEN t1.id is not null THEN t2.stock_code  ELSE t.stock_code END       AS stock_code
           ,CASE WHEN t1.id is not null THEN t2.quantity  ELSE t.quantity END           AS quantity
           ,CASE WHEN t1.id is not null THEN t2.amount  ELSE t.amount END               AS amount
           ,CASE WHEN t1.id is not null THEN t2.order_fee  ELSE t.order_fee END         AS order_fee
           ,CASE WHEN t1.id is not null THEN t2.proceeds  ELSE t.proceeds END           AS proceeds
           ,CASE WHEN t1.id is not null THEN t2.cost_change  ELSE t.cost_change END     AS cost_change
           ,CASE WHEN t1.id is not null THEN t2.realized_pnl  ELSE t.realized_pnl END   AS realized_pnl
           ,t.ds
    FROM
    (
        SELECT  t.ds
               ,replace(t.ds,'-','') AS ds_nosh
               ,t.account_owner_id
               ,t.client_id
               ,t.member_id
               ,t.hs_no
               ,t.asset_account_id
               ,t.fund_account
               ,t.order_id
               ,'SA'                    AS exchange_type
               ,'SAR'                   AS money_type
               ,2                       AS order_status
               ,max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end) as include_close
               ,MAX(t.is_wearing)       AS is_wearing
               ,MAX(t.entrust_bs)       AS entrust_bs
               ,MIN(t.trade_date)       AS st_trade_date
               ,MAX(t.trade_date)       AS ed_trade_date
               ,MAX(t.stock_code)       AS stock_code
               ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then 
                   sum(case when t.bfo_current_share*t.add_share<0 then t.add_share else 0 end) 
                   else sum(t.add_share) end as quantity
               ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then 
                   sum(case when t.bfo_current_share*t.add_share<0 then t.amount else 0 end) 
                   else sum(t.amount) end as amount
               --  委托单费用这里的处理意义不大，有穿仓的订单的总的委托单费用数据无参考意义
               ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then
                   sum(case when t.bfo_current_share*t.add_share<0 then t.entrust_fee else 0 end)
                   else sum(t.entrust_fee) end as order_fee
               ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then
                   sum(case when t.bfo_current_share*t.add_share<0 then t.proceeds else 0 end)
                   else sum(t.proceeds) end as proceeds
               ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then
                   sum(case when t.bfo_current_share*t.add_share<0 then t.cost_change else 0 end) 
                   else sum(t.cost_change) end  as cost_change
               ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then
                   sum(case when t.bfo_current_share*t.add_share<0 then t.realized_pnl else 0 end)
                   else sum(t.realized_pnl) end as realized_pnl
        FROM (
            select distinct ds,asset_account_id,order_id from {dws}.{dws_sas_ast_trade_cost_detail_di}
            WHERE ds >= '{start_date}'
            AND ds <= '{end_date}'
            AND exchange_type = 'SA'
            AND order_status <> 0
        ) all_tb
        join 
        (
            SELECT 
                init_date,
                id,
                account_owner_id,
                client_id,
                member_id,
                hs_no,
                asset_account_id,
                fund_account,
                exchange_type,
                money_type,
                order_id,
                order_status,
                from_source_id,
                from_source_sub_id,
                sequence_no,
                entrust_bs,
                entrust_type,
                entrust_way,
                from_source_type,
                data_type,
                assignment_type,
                flag_bit,
                transfer_biz_type,
                balance_log_date,
                trade_date,
                trade_time,
                stock_code,
                is_first_open,
                is_wearing,
                operate_type,
                add_share,
                price,
                bfo_current_share,
                bfo_avg_cost_price,
                bfo_avg_cost_price_with_fee,
                end_current_share,
                end_avg_cost_price,
                end_avg_cost_price_with_fee,
                last_end_price_with_fee,
                entrust_fee,
                fee,
                amount,
                proceeds,
                cost_change,
                current_cost,
                realized_pnl,
                up_order_id,
                status,
                features,
                contract_size,
                fix_amount,
                entrust_full_qty,
                last_send_time,
                created_time,
                updated_time,
                ds
            from {dws}.{dws_sas_ast_trade_cost_detail_di}
            WHERE ds >= '{start_date}'
            AND ds <= '{end_date}'
            AND exchange_type = 'SA'
        ) t
        on all_tb.ds=t.ds and all_tb.asset_account_id=t.asset_account_id and all_tb.order_id=t.order_id
        GROUP BY  t.ds
                 ,t.account_owner_id
                 ,t.client_id
                 ,t.member_id
                 ,t.hs_no
                 ,t.asset_account_id
                 ,t.fund_account
                 ,t.order_id
    ) t
    LEFT JOIN {dwd}.{dwd_sas_trd_stock_trade_order_df} t1
    ON t.order_id = t1.id AND t.ds_nosh > t1.first_trade_date
    LEFT JOIN
    (
        SELECT  account_owner_id
               ,client_id
               ,member_id
               ,hs_no
               ,asset_account_id
               ,fund_account
               ,order_id
               ,'SA'               AS exchange_type
               ,'SAR'              AS money_type
               ,2                  AS order_status
               ,max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end) as include_close
               ,MAX(is_wearing)    AS is_wearing
               ,MAX(entrust_bs)    AS entrust_bs
               ,MIN(trade_date)    AS st_trade_date
               ,MAX(trade_date)    AS ed_trade_date
               ,MAX(stock_code)    AS stock_code
               ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then 
                   sum(case when t.bfo_current_share*t.add_share<0 then t.add_share else 0 end) 
                   else sum(t.add_share) end as quantity
               ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then 
                   sum(case when t.bfo_current_share*t.add_share<0 then t.amount else 0 end) 
                   else sum(t.amount) end as amount
               --  委托单费用这里的处理意义不大，有穿仓的订单的总的委托单费用数据无参考意义
               ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then
                   sum(case when t.bfo_current_share*t.add_share<0 then t.entrust_fee else 0 end)
                   else sum(t.entrust_fee) end as order_fee
               ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then
                   sum(case when t.bfo_current_share*t.add_share<0 then t.proceeds else 0 end)
                   else sum(t.proceeds) end as proceeds
               ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then
                   sum(case when t.bfo_current_share*t.add_share<0 then t.cost_change else 0 end) 
                   else sum(t.cost_change) end  as cost_change
               ,case when max(case when t.bfo_current_share*t.add_share<0 then 1 else 0 end)=1 then
                   sum(case when t.bfo_current_share*t.add_share<0 then t.realized_pnl else 0 end)
                   else sum(t.realized_pnl) end as realized_pnl
        FROM {dws}.{dws_sas_ast_trade_cost_detail_di} t
        WHERE exchange_type = 'SA'
        GROUP BY  account_owner_id
                 ,client_id
                 ,member_id
                 ,hs_no
                 ,asset_account_id
                 ,fund_account
                 ,order_id
    ) t2
    ON t1.id = t2.order_id
    """
    insert_sql = f"""
    insert overwrite table {ads}.{ads_sa_app_order_realized_pnl_di} partition(ds,market)
    SELECT
        tt.ds               as init_date        -- 各市场交易日
        ,tt.account_owner_id
        ,tt.client_id
        ,tt.member_id
        ,tt.hs_no
        ,tt.asset_account_id
        ,tt.fund_account
        ,tt.exchange_type
        ,tt.money_type
        ,tt.order_id
        ,tt.order_status
        ,tt.is_wearing
        ,tt.entrust_bs
        ,tt.st_trade_date
        ,tt.ed_trade_date
        ,tt.stock_code
        ,bif.stock_name
        ,bif.stock_type
        ,bif.stock_name_sa
        ,bif.stock_name_en
        ,tt.quantity
        ,tt.amount
        ,tt.order_fee
        ,tt.proceeds
        ,tt.cost_change
        ,tt.realized_pnl
        ,tt.include_close
        ,now() as created_time
        ,now() as updated_time
        ,tt.ds
        ,tt.exchange_type as market
    FROM 
    (

        SELECT
             t.account_owner_id
            ,t.client_id
            ,t.member_id
            ,t.hs_no
            ,t.asset_account_id
            ,t.fund_account
            ,t.exchange_type
            ,t.money_type
            ,t.order_id
            ,t.order_status
            ,t.is_wearing
            ,t.entrust_bs
            ,t.st_trade_date
            ,t.ed_trade_date
            ,t.stock_code
            ,t.quantity
            ,t.amount
            ,t.order_fee
            ,t.proceeds
            ,t.cost_change
            ,t.realized_pnl
            ,t.include_close
            ,t.ds
            ,t.max_ds
        FROM ads_sa_app_order_realized_pnl_di_us t 
        union all
        SELECT
             t1.account_owner_id
            ,t1.client_id
            ,t1.member_id
            ,t1.hs_no
            ,t1.asset_account_id
            ,t1.fund_account
            ,t1.exchange_type
            ,t1.money_type
            ,t1.order_id
            ,t1.order_status
            ,t1.is_wearing
            ,t1.entrust_bs
            ,t1.st_trade_date
            ,t1.ed_trade_date
            ,t1.stock_code
            ,t1.quantity
            ,t1.amount
            ,t1.order_fee
            ,t1.proceeds
            ,t1.cost_change
            ,t1.realized_pnl
            ,t1.include_close
            ,t1.ds
            ,t1.ds as max_ds
        FROM ads_sa_app_order_realized_pnl_di_sa t1 
    ) tt
    left join
    (
        SELECT ds
            ,stock_code
            ,max(stock_name)    as stock_name
            ,max(stock_type)    as stock_type
            ,max(stock_name_en) as stock_name_en
            ,max(stock_name_sa) as stock_name_sa
        FROM {dim}.{dim_sa_pub_stock_basic_inf_df}
        WHERE ds >= '{start_date}' AND ds <= date_add('{end_date}',10)
        group by ds,stock_code
    ) bif
    on tt.max_ds=bif.ds and tt.stock_code = bif.stock_code
    """

    ####==========================================================================Code========================================================================================================####

    # Create temporary view
    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    spark.sql(ads_sa_app_order_realized_pnl_di_us).createOrReplaceTempView("ads_sa_app_order_realized_pnl_di_us")
    spark.sql(ads_sa_app_order_realized_pnl_di_sa).createOrReplaceTempView("ads_sa_app_order_realized_pnl_di_sa")
    spark.sql(insert_sql)


main()
