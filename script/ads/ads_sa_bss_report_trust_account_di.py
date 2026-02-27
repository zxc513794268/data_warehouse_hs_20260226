#!/usr/bin/python
# -*- coding: utf-8 -*-
#**************************************************************************************************
# Program Name          : ads_sa_bss_report_trust_account_di.py
# Program Version       : V8.00
# Function Description  : ads_report_script
# Business Description  : sahm 15号报表
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2024-07-31
# Data Source           :
# LOG                   :
# 20250425 新增2001报表pre_2001字段值计算,优化option_exercise_assignment非展示日交收金额延后展示的逻辑
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime


def main():
    ####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_trust_account_di").enableHiveSupport().getOrCreate()
    ####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    start_date = str(sys.argv[1])
    #start_date = '2023-01-05'

    end_date = str(sys.argv[2]) if len(sys.argv) > 2 else start_date
    t_target = 'ads_sa_bss_report_trust_account_di'

    #资金流水表
    dwd_sas_ast_asset_money_balance_pat_di = 'dwd_sas_ast_asset_money_balance_pat_di'

    dws_sas_trd_client_trade_success_detail_di = 'dws_sas_trd_client_trade_success_detail_di'

    dws_sas_pty_account_base_info_di = 'dws_sas_pty_account_base_info_di'

    dws_sas_trd_client_fund_jour_di = 'dws_sas_trd_client_fund_jour_di'

    dwd_sas_pub_report_include_biz_code_df = 'dwd_sas_pub_report_include_biz_code_df'

    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'

    dim_sa_trade_date_df = 'dim_sa_trade_date_df'

    dws_sas_ast_client_stock_inf_di = 'dws_sas_ast_client_stock_inf_di'

    dim_sa_calendar_manually_df = 'dim_sa_calendar_manually_df'
    #客户类型
    clientType = {0: 'NOSETUP', 1: 'PERSONAL', 2: 'ORGANIZATION', 3: 'HOUSE', 4: 'STAFF', 5: 'INSTITUTION'
        , 6: 'CORPORATION', 7: 'INVESTMENTIMMIQRATION', 8: 'DMA_VOID', 9: 'JOINT_STAFF', 10: 'JOINT'
        , 11: 'JOINT_DISCRETIONARY', 12: 'JOINT_STAFFRELATED', 13: 'DMA', 14: 'discretionaryAorC', 15: 'counterParty'
        , 16: 'STAFF_RELATIVE_ACCOUNT', 17: 'ESCROW_A_C',18: 'GCC_Citizen',19: 'GCC_Resident'}

    print("跑数区间 FROM" + f"start_date:{start_date}" + f"  To endDate:${end_date}")
    ####===================================================================SQL==========================================================================================####

    # 初始化表数据
    ads_sa_bss_report_trust_account_di_01 = f"""
    WITH dim_init as (
        SELECT  a.trade_date
               ,a.sa_trade_status
               ,a.us_trade_status
               ,a.sa_settle_status
               ,a.us_settle_status
               ,b.hk_settle_status
               ,lag(a.us_trade_status,1,0) over(order by a.trade_date ) as last_us_trade_status
               ,lag(a.us_settle_status,1,0) over(order by a.trade_date ) as last_us_settle_status
               ,case when a.us_trade_status=1 and a.us_settle_status=0 then 1 else 0 end as us_half_status
               ,CASE WHEN a.us_trade_status=0 AND COALESCE(b.hk_settle_status,0)=0 AND a.sa_trade_status=1 THEN 0
                    WHEN  COALESCE(b.hk_settle_status,0)=1 AND a.sa_trade_status=1 THEN 1
                    ELSE a.us_settle_status  END AS us_clear_status
        FROM {dim}.{dim_sa_pub_trade_date_df} a
        LEFT JOIN {dim}.{dim_sa_trade_date_df} b
        ON a.trade_date = b.trade_date
    ), dim_tmp as (
    select
         t.trade_date
        ,t.sa_trade_status
        ,t.us_trade_status
        ,t.sa_settle_status
        ,t.us_settle_status
        ,t.us_half_status
        ,case 
            when c.us_clear_status is not null then c.us_clear_status
            when t.last_us_trade_status=1 and t.last_us_settle_status=0 then 0 
            when t.us_trade_status=1 and t.us_settle_status=0 then 1
            else  t.us_clear_status end as us_clear_status
    from dim_init t
    left join {dim}.{dim_sa_calendar_manually_df} c
    on t.trade_date=c.trade_date
    ),cte AS (
        SELECT
            trade_date
            ,if(sa_trade_status<>1,0,1) as sa_trade_status
            ,if(us_trade_status<>1,0,1) as us_trade_status
            ,if(us_settle_status<>1,0,1) as us_settle_status    -- T日是否美股交收日
            ,if(sa_settle_status<>1,0,1) as sa_settle_status    -- T日是否沙股交收日
            ,us_clear_status
            ,lag(us_trade_status,1,0) over(order by trade_date ) as last_us_trade_status
            ,lag(sa_trade_status,1,0) over(order by trade_date ) as last_sa_trade_status
            ,lag(us_clear_status,1,0) over(order by trade_date ) as last_us_clear_status
            ,lag(us_half_status,1,0) over(order by trade_date ) as last_us_half_status
            ,lead(trade_date,1,date_add(trade_date,1)) over(order by trade_date ) as t1_trade_date    -- T+1营业日
            ,lead(sa_trade_status,1,0) over(order by trade_date ) as t1_sa_trade_status  -- T+1是否沙股交易日
            ,lead(us_trade_status,1,0) over(order by trade_date ) as t1_us_trade_status  -- T+1是否美股交易日
            ,lead(us_settle_status,1,0) over(order by trade_date ) as t1_us_settle_status  -- T+1是否美股交收日
            ,lead(sa_settle_status,1,0) over(order by trade_date ) as t1_sa_settle_status  -- T+1日是否沙股交收日
            ,lead(us_clear_status,1,0) over(order by trade_date ) as t1_us_clear_status  -- T+1日是否美股清算日
            ,CASE WHEN us_settle_status <> 0 THEN trade_date END AS settle_date
            ,COUNT(CASE WHEN us_settle_status <> 0 THEN 1 END) OVER (ORDER BY trade_date) AS settle_rn
        FROM dim_tmp 
        where sa_trade_status<>0 or us_trade_status<>0
    ),settle_detail AS
    (
        SELECT
             c1.trade_date
            ,c1.settle_rn
            ,c1.sa_trade_status
            ,c1.us_trade_status
            ,c1.us_settle_status
            ,c1.sa_settle_status
            ,c1.us_clear_status
            ,c1.last_us_trade_status
            ,c1.last_sa_trade_status
            ,c1.last_us_clear_status
            ,c1.last_us_half_status
            ,COALESCE(c3.trade_date,c2.trade_date, c1.trade_date) AS next_us_settle_date   -- T日的下一个美股交收日
            ,c1.t1_trade_date
            ,c1.t1_us_settle_status
            ,c1.t1_us_trade_status
            ,c1.t1_sa_settle_status
            ,c1.t1_sa_trade_status
            ,c1.t1_us_clear_status
            ,case 
                when c1.us_settle_status=1 and c1.sa_settle_status=0 
                and c1.t1_sa_trade_status=1 and c1.t1_us_trade_status=0 then 1 else 0 end   AS is_deleted_day    -- 当天美股资金号数据是否删除
            ,datediff(COALESCE(c3.trade_date,c2.trade_date, c1.trade_date),c1.trade_date) as datediff
            ,row_number() over(partition by COALESCE(c3.trade_date,c2.trade_date, c1.trade_date) order by c1.trade_date) as rn
            ,count(c1.trade_date) over(partition by COALESCE(c3.trade_date,c2.trade_date)) as settle_day_cnt
        FROM cte c1
        LEFT JOIN cte c2 ON c1.us_settle_status=1 and c2.us_settle_status=1 and c1.settle_rn + 1 = c2.settle_rn 
        LEFT JOIN cte c3 ON c1.us_settle_status=0 and c3.us_settle_status=1 and c1.settle_rn + 1 = c3.settle_rn
        where !(c1.us_settle_status=1 and c1.sa_settle_status=0 and c1.t1_sa_trade_status=1 and c1.t1_us_trade_status=0)
    ),settle as 
    (-- 目前只考虑settle_day_cnt=2的情况,非删除日且营业日出现settle_day_cnt>3(即连续有效3个营业日出现T+1交收日相同)的情况需要确认当前逻辑是否满足
    select
        trade_date
        ,settle_rn
        ,settle_day_cnt
        ,rn
        ,sa_trade_status
        ,us_trade_status
        ,sa_settle_status
        ,us_settle_status
        ,us_clear_status
        ,t1_trade_date
        ,t1_us_settle_status
        ,t1_us_trade_status
        ,t1_sa_settle_status
        ,t1_sa_trade_status
        ,t1_us_clear_status
        ,is_deleted_day
        ,case when settle_day_cnt>1 and rn=settle_day_cnt  and sa_trade_status=1 then us_clear_status
              when settle_day_cnt>1 and rn=1  and t1_sa_trade_status=1 then IF(t1_us_clear_status=1,0,1) 
              else 0 end as is_t1_set0
       ,lag(trade_date,1,date_sub(trade_date,1)) over(order by trade_date) as last_business_date
       ,next_us_settle_date
    from settle_detail
    ),asset_money_balance_pat_set as 
    (-- is_t1_set0=1时当天settle_t1_amount置为0
        SELECT
             t.account_owner_id
            ,t.fund_account
            ,t.currency
            ,t.money_holding_balance
            ,case when settle.is_t1_set0=1 then 0 else t.settle_t1_amount                 END AS settle_t1_amount
            ,t.settle_t2_amount
            ,t.money_current_balance
            ,t.penalty 
            ,t.short_penalty
            ,case 
                when settle.is_t1_set0=1 then greatest(t.money_holding_balance,0) 
                else greatest(t.money_holding_balance + least(t.settle_t1_amount,0),0)  END AS amount_segregated
            ,case 
                when settle.is_t1_set0=1 then  greatest(0 - greatest(t.money_holding_balance,0),0)
                ELSE greatest(abs(least(t.settle_t1_amount,0)) - greatest(t.money_holding_balance,0),0) END AS buy_remaining
            ,case when settle.trade_date is null then 1 else 0 end                      as is_deleted_day
            ,coalesce(settle.us_settle_status,0)                                AS is_us_settle_day
            ,coalesce(settle.sa_settle_status,0)                                AS is_sa_settle_day
            ,settle.next_us_settle_date                                         AS next_us_settle_day
            ,coalesce(settle.is_t1_set0,0)                                      AS is_t1_set0
            ,settle.last_business_date                                          AS last_business_date
            ,t.ds
        FROM {dwd}.{dwd_sas_ast_asset_money_balance_pat_di} t
        left join settle on t.ds=settle.trade_date
        WHERE  t.currency='USD'
    )
    SELECT  pat.ds                                                              AS business_date
        ,pat.account_owner_id
        ,pat.fund_account
        ,base_info.english_name
        ,pat.currency                                                       AS money_type
        ,case base_info.money_account_category 
            WHEN 1 THEN 'C' 
            WHEN 2 THEN 'M' 
            WHEN 3 THEN 
                case when  base_info.account_product='SA-CASH' then 'comp-c' else 'comp-m' end
            else '' end                                                     AS account_type
        ,nvl(base_info.org_flag,0)                                          AS org_flag
        ,case base_info.org_flag
            WHEN 0   THEN '{clientType[0]}'
            WHEN 1   THEN '{clientType[1]}'
            WHEN 2   THEN '{clientType[2]}'
            WHEN 3   THEN '{clientType[3]}'
            WHEN 4   THEN '{clientType[4]}'
            WHEN 5   THEN '{clientType[5]}'
            WHEN 6   THEN '{clientType[6]}'
            WHEN 7   THEN '{clientType[7]}'
            WHEN 8   THEN '{clientType[8]}'
            WHEN 9   THEN '{clientType[9]}'
            WHEN 10  THEN '{clientType[10]}'
            WHEN 11  THEN '{clientType[11]}'
            WHEN 12  THEN '{clientType[12]}'
            WHEN 13  THEN '{clientType[13]}'
            WHEN 14  THEN '{clientType[14]}'
            WHEN 15  THEN '{clientType[15]}'
            WHEN 16  THEN '{clientType[16]}'
            WHEN 17  THEN '{clientType[17]}'
            WHEN 18  THEN '{clientType[18]}'
            WHEN 19  THEN '{clientType[19]}'
            else '{clientType[0]}' end                                      AS client_type
        ,nvl(pref.amount_segregated,0)                                      AS amount_segregated_pre
        ,nvl(pat.money_holding_balance,0)                                   AS available_balance_pre
        ,nvl(pat.settle_t1_amount,0)                                        AS today_settlement 
        ,nvl(pat.settle_t2_amount,0)                                        AS settle_t2_amount
        ,nvl(pat.money_current_balance,0)                                   AS money_current_balance
        ,nvl(pat.penalty,0)                                                 AS penalty
        ,nvl(pat.short_penalty,0)                                           AS short_penalty
        ,nvl(pat.settle_t1_amount,0) + nvl(pat.money_holding_balance,0)     AS net_balance_before_2001
        ,0                                                                  AS internal_transfer_in
        ,0                                                                  AS internal_transfer_out
        ,0                                                                  AS short_sell_im_t1
        ,0                                                                  AS received_cash_collateral
        ,pat.amount_segregated - nvl(pref.amount_segregated,0)              AS `change`
        ,pat.amount_segregated                                              AS amount_segregated
        ,least(pat.money_holding_balance,0)+abs(least(nvl(pref.money_holding_balance,0),0)) AS repayment_of_margin
        ,coalesce(app.clear_balance,0)                                      AS option_exercise_assignment
        , 0-greatest(nvl(pref.settle_t1_amount,0),0)                        AS pre_sell
        ,nvl(pref.buy_remaining,0)                                          AS pre_buy_remaining
        ,0                                                                  AS t_sell
        ,least(abs(greatest(pat.money_holding_balance,0)),abs(least(pat.settle_t1_amount,0))) AS t_buy_initial
        ,coalesce(fjd.pre_2001,0)                                           AS pre_2001
        ,pat.is_us_settle_day                                               AS is_us_settle_day
        ,pat.is_sa_settle_day                                               AS is_sa_settle_day
        ,pat.next_us_settle_day                                             AS next_us_settle_day
        ,pat.is_t1_set0                                                     AS is_t1_set0
        ,pat.last_business_date
        ,pat.is_deleted_day                                                 AS is_deleted_day
        ,pat.ds
    FROM 
    (
        SELECT
            account_owner_id
            ,fund_account
            ,currency
            ,money_holding_balance
            ,settle_t1_amount
            ,settle_t2_amount
            ,money_current_balance
            ,penalty 
            ,short_penalty
            ,amount_segregated
            ,buy_remaining as t_buy_remaining
            ,is_deleted_day
            ,is_us_settle_day
            ,is_sa_settle_day
            ,next_us_settle_day
            ,is_t1_set0
            ,last_business_date
            ,ds
        FROM asset_money_balance_pat_set 
        WHERE ds>='{start_date}' and ds<='{end_date}'
    )  pat
    LEFT JOIN {dws}.{dws_sas_pty_account_base_info_di} base_info
    on pat.ds=base_info.ds and pat.account_owner_id=base_info.account_owner_id 
    and pat.fund_account=base_info.fund_account
    LEFT JOIN asset_money_balance_pat_set pref
    on pref.ds=pat.last_business_date and pat.account_owner_id=pref.account_owner_id  and pat.fund_account=pref.fund_account
    left join 
    (
        SELECT
            ds
            ,account_owner_id
            ,fund_account
            ,-sum(IF(entrust_bs in (1,3),-clear_balance,clear_balance)) as clear_balance
        FROM {dws}.{dws_sas_trd_client_trade_success_detail_di}
        where ds>=date_sub('{start_date}',15) and ds<='{end_date}'
        and flag_bit&(2+4) in (2,4) -- 注意：需要改成按位获取
        and exchange_type = 'P'        
        and security_type <> 8192
        and date_back_fund = trade_date
        GROUP BY ds,account_owner_id,fund_account
    ) app
    on pat.ds>=app.ds and pat.last_business_date<app.ds and pat.is_deleted_day=0 
    and pat.account_owner_id=app.account_owner_id and pat.fund_account=app.fund_account
    left join
    (
        SELECT
             bps.ds                 as ds
            ,bps.account_owner_id   as account_owner_id
            ,bps.fund_account       as fund_account
            ,sum(b.pre_2001)        as pre_2001
        FROM asset_money_balance_pat_set bps
        left join
        (
            select	t.ds
                    ,t.account_owner_id
                    ,t.fund_account                                  
                    ,-1*sum(CASE WHEN t.transfer_biz_type = 42 THEN t.occur_balance
                                WHEN t.occur_balance > 0 THEN t.occur_balance 
                                WHEN t.occur_balance <= 0 THEN t.occur_balance ELSE 0 END
                            )             AS pre_2001
            from {dws}.{dws_sas_trd_client_fund_jour_di} t
            join {dwd}.{dwd_sas_pub_report_include_biz_code_df} t1
            ON t.transfer_biz_type = t1.biz_code AND t1.status <> -99 AND t1.report_no =14 and t1.biz_code_type=2
            and t1.biz_data_type=1 and t1.status=1
            where t.ds>=date_sub('{start_date}',15) and t.ds<='{end_date}'
            and t.status<>-99 and t.money_type='USD'
            group by t.ds,t.account_owner_id,t.fund_account
        ) b
        on  bps.account_owner_id=b.account_owner_id
            and bps.fund_account = b.fund_account
            and bps.ds>=b.ds
            and b.ds>bps.last_business_date
            where bps.is_deleted_day=0
        group by bps.ds,bps.account_owner_id,bps.fund_account
    ) fjd
    on pat.account_owner_id = fjd.account_owner_id and pat.fund_account = fjd.fund_account and pat.ds = fjd.ds
    """
    # 使用4号报表过滤条件&15号字段过滤条件过滤无效数据
    insert_sql = f"""
    insert overwrite table {ads}.{t_target} partition(ds)
    SELECT  t.business_date
           ,t.account_owner_id
           ,t.fund_account
           ,t.english_name
           ,1000                AS ae_code
           ,t.money_type
           ,t.account_type
           ,'NA'                AS  product
           ,t.org_flag
           ,t.client_type
           ,t.amount_segregated_pre
           ,t.available_balance_pre
           ,t.today_settlement
           ,t.net_balance_before_2001
           ,t.internal_transfer_in
           ,t.internal_transfer_out
           ,t.short_sell_im_t1
           ,t.received_cash_collateral
           ,t.change
           ,t.amount_segregated
           ,t.repayment_of_margin
           ,t.option_exercise_assignment
           ,t.pre_sell
           ,t.pre_buy_remaining
           ,t.t_sell
           ,t.t_buy_initial
           ,t.pre_2001            as pre_2001 
           ,'system'            as created_by
           ,'system'            as updated_by
           ,now()               as created_time
           ,now()               as updated_time
           ,t.is_us_settle_day
           ,t.is_sa_settle_day
           ,t.next_us_settle_day
           ,t.is_t1_set0
           ,t.last_business_date
           ,t.is_deleted_day
           ,t.ds
    from ads_sa_bss_report_trust_account_di_01 t 
    left join 
    (
        SELECT stock_account
             , ds
             , SUM(CASE WHEN position_status = 1 THEN market_value ELSE 0 END) AS long_market_value
             , SUM(CASE WHEN position_status = 2 THEN market_value ELSE 0 END) AS short_market_value
        FROM {dws}.{dws_sas_ast_client_stock_inf_di}
        WHERE ds>='{start_date}' and ds<='{end_date}' 
        and money_type='USD'
        GROUP BY stock_account, money_type, ds
    ) t1 
    on t.ds=t1.ds and t.fund_account=t1.stock_account
    where t.available_balance_pre<>0 
    or t.today_settlement<>0 
    or t.settle_t2_amount<>0
    or t.money_current_balance<>0
    or (nvl(t1.long_market_value,0)+nvl(t1.short_market_value,0))<>0
    or t.penalty<>0
    or t.short_penalty<>0
    or (t.money_current_balance+nvl(t1.long_market_value,0)-abs(nvl(t1.short_market_value,0)))<>0
    OR (abs(amount_segregated_pre)+abs(available_balance_pre)+abs(today_settlement)+abs(net_balance_before_2001)+abs(change)+abs(amount_segregated)+abs(repayment_of_margin)+abs(option_exercise_assignment)+abs(pre_sell)+abs(pre_buy_remaining)
+abs(t_buy_initial)+abs(pre_2001))>0
    """
####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    # 创建临时表
    spark.sql(ads_sa_bss_report_trust_account_di_01).createOrReplaceTempView("ads_sa_bss_report_trust_account_di_01")
    # 插入数据
    spark.sql(insert_sql)


main()
