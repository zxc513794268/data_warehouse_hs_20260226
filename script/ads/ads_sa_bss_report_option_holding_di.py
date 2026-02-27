#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_option_holding_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : 92号报表-本报表查询历史某天的期权持仓情况，只可查询历史。以期权为维度，列出每只期权持有的用户名单。
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : lin.geng
# Create Date           : 2023-10-31
# Data Source           : dws_sas_trd_branch_holding_detail_pat_jour_di,dws_sas_pty_account_base_info_di,dws_sas_ast_client_stock_inf_di,dim_sa_pub_stock_basic_inf_df,dws_sas_var_stock_price_inf_di,
#                         dws_sas_pty_user_info_df,dwd_sas_trd_trade_view_for_app_di
# Log                   :
#**************************************************************************************************

# CREATE EXTERNAL TABLE `sahm_ads.ads_sa_bss_report_option_holding_di`(
#     `report_uuid` string COMMENT '唯一标识regexp_replace(reflect("java.util.UUID", "randomUUID"), "-", "")',
#     `report_date` string COMMENT '报表日期(营业日)yyyy-MM-dd',
#     `market` string COMMENT '市场',
#     `stock_code` string COMMENT '证券代码',
#     `market_price` decimal(32,9) COMMENT '收盘价',
#     `client_id` string COMMENT '客户号',
#     `fund_account` string COMMENT '资金账号',
#     `client_name` string COMMENT '客户姓名',
#     `account_status` int COMMENT '账户状态。1=正常；2=冻结；3=挂失；4=销户；5=休眠',
#     `nationality` string COMMENT '国籍',
#     `money_account_category` string COMMENT '账户类别CASH\MARGIN\Comprehensive',
#     `money_type` string COMMENT '币种',
#     `position_status` string COMMENT '证券多空状态 当position状态=1：做多 当position状态=2.为做空',
#     `holding` decimal(32,9) COMMENT '已交收数量（区分做多和沽空，沽空为负数）',
#     `underdue` decimal(32,9) COMMENT '未交收数量 （区分做多和沽空，沽空为负数）',
#     `net_holding` decimal(32,9) COMMENT '当前数量（账面数量）',
#     `current_quantity` decimal(32,9) COMMENT '期权持仓数量',
#     `unavailability` decimal(32,9) COMMENT '不可用数量',
#     `available` decimal(32,9) COMMENT '可用数量',
#     `notional_amount` decimal(32,9) COMMENT '名义金额',
#     `net_market_value` decimal(32,9) COMMENT '账面市值',
#     `custodian` string COMMENT '托管商',
#     `sub_custodian` string COMMENT '子仓',
#     `trade_platform` string COMMENT '交易平台',
#     `wht_rate` decimal(32,9) COMMENT '预扣税优惠税率 （%）',
#     `custodian_account_number` string COMMENT '托管商账户',
#     `init_margin` decimal(32,9) COMMENT '期权保证金',
#     `average_cost` decimal(32,9) COMMENT '合约成本',
#     `mtm_profit` decimal(32,9) COMMENT '浮动盈亏',
#     `created_by` string COMMENT '创建人',
#     `updated_by` string COMMENT '更新人',
#     `created_time` timestamp COMMENT '创建时间',
#     `updated_time` timestamp COMMENT '更新时间'
# )
# COMMENT '92号报表-期权持仓'
# PARTITIONED BY (
#     `ds` string)
# ROW FORMAT SERDE
# 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
# STORED AS INPUTFORMAT
# 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
# OUTPUTFORMAT
# 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
# LOCATION
# 's3a://sa-hs-onedata-feature/batch/sahm_ads/ads_sa_bss_report_option_holding_di'


from pyspark.sql import SparkSession
import sys
import datetime

def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_option_holding_di").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter =====================================================================================####

    #defined variable
    last_date = str(sys.argv[1])
    target_table = 'ads_sa_bss_report_option_holding_di'
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    dws_sas_trd_branch_holding_detail_pat_jour_di = 'dws_sas_trd_branch_holding_detail_pat_jour_di' # 子仓流水
    dws_sas_ast_client_stock_inf_di = 'dws_sas_ast_client_stock_inf_di' # 客户持仓
    dws_sas_pty_account_base_info_di = 'dws_sas_pty_account_base_info_di'
    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'
    dim_sa_pub_stock_basic_inf_df = 'dim_sa_pub_stock_basic_inf_df'
    dws_sas_var_stock_price_inf_di = 'dws_sas_var_stock_price_inf_di'
    dwd_sas_trd_trade_view_for_app_di = 'dwd_sas_trd_trade_view_for_app_di'
    dwd_sas_pty_fix_account_df = 'dwd_sas_pty_fix_account_df'


    ####=========================================================================SQL==========================================================================================####


    sql00 = f"""
        select 
            client_id,
            fund_account,
            exchange_type, --P
            currency, --USD
            stock_code,           
            case when entrust_side = 1 then 1 when entrust_side = 4 then 2 end as position_status,
            money_type, --4
            market,  --2
            stock_type,
            sum(nvl(total_quantity,0)) as total_quantity,
            sum(nvl(gloss_amount,0)) as gloss_amount
        from {dwd}.{dwd_sas_trd_trade_view_for_app_di}
        where 1=1
        and status <> -99
        and entrust_side in (1,4)
        and stock_type = 8192
        and exchange_type='P'
        group by client_id,
            fund_account,
            exchange_type,
            currency,
            stock_code,           
            case when entrust_side = 1 then 1 when entrust_side = 4 then 2 end,
            money_type,
            market,
            stock_type
    """

    sql01 = f"""
        select 
            t1.client_id,
            t1.account_owner_id,
            t1.fund_account,
            t1.balance_log_date,
            t1.market,
            t1.stock_code,
            t1.exchange_type, --SA
            t1.money_type, --SAR
            t1.currency,
            t1.custodian_id,
            t1.custodian_name,
            t1.branch_id,
            t1.branch_name,
            t1.settle_quantity,
            t1.settle_t1_quantity,
            t1.settle_t2_quantity,
            t1.settle_tn_quantity,
            t1.settle_overdue_quantity,
            t1.settle_quantity as holding,
            t1.underdue,
            t1.net_holding,
            
            t2.init_date as                     t2_init_date,--自然日
            t2.client_id as                     t2_client_id,
            t2.stock_account as                 t2_stock_account,
            t2.stock_code as                    t2_stock_code,
            t2.stock_type as                    t2_stock_type,
            t2.exchange_type as                 t2_exchange_type, --SA
            t2.money_type as                    t2_money_type, --SAR
            t2.last_price as                    t2_last_price, --收盘价
            t2.cost_price as                    t2_cost_price, --买入均价
            t2.position_status as               t2_position_status, --证券多空状态 当position状态=1：做多 当position状态=2.为做空
            t2.trade_platform as                t2_trade_platform,
            t2.stock_status as                  t2_stock_status, --股票状态
            t2.first_holding_date as            t2_first_holding_date, --首次持仓日期
            t2.last_holding_date as             t2_last_holding_date, --最新持仓日期
            t2.init_margin_amount as            t2_init_margin_amount, --初始保证金金额
            t2.current_quantity as              t2_current_quantity,
            t2.trade_freeze_balance_share as    t2_trade_freeze_balance_share,
            t2.other_freeze_balance_share as    t2_other_freeze_balance_share,
            t2.law_freeze_balance_share as      t2_law_freeze_balance_share,
            t2.inflated_share as                t2_inflated_share,
            t2.unavailability as                t2_unavailability_old,
                        
            t3.client_id as                     t3_client_id,
            t3.fund_account as                  t3_fund_account,
            t3.english_name as                  t3_english_name,
            t3.money_account_status as          t3_money_account_status , --账户状态
            t3.money_account_category as        t3_money_account_category,
            t3.owner_status as                  t3_owner_status , --客户状态 1：正常，2：冻结，3：挂失，4：销户，5：休眠
            t3.wht_rate as                      t3_wht_rate,
            
            t4.client_id as                     t4_client_id,
            t4.member_id as                     t4_member_id,
            t4.hs_no as                         t4_hs_no,
            t4.bss_id as                        t4_bss_id,
            t4.name as                          t4_name,
            t4.account_owner_name as            t4_account_owner_name,
            t4.nationality_code as              t4_nationality_code , --国籍地区 [CHN，HKG，MAC，TWN, DEU]
            
            t5.stock_code as                    t5_stock_code,
            t5.stock_type as                    t5_stock_type,
            t5.exchange_type as                 t5_exchange_type,
            t5.linked_stock as                  t5_linked_stock , --关联股票
            t5.contract_size as                 t5_contract_size , --合约数量
            t5.delivery_quantity as             t5_delivery_quantity , --交割数量
            t5.money_type as                    t5_money_type , --币种：1人民币，2港元，3美元
            t5.product_type as                  t5_product_type,
            
            t6.trade_date as                    t6_trade_date,
            t6.market_type as                   t6_market_type,
            t6.money_type as                    t6_money_type,
            t6.stock_code as                    t6_stock_code,
            t6.last_price as                    t6_last_price , --此处用于计算期权关联正股对应的收盘价
            t6.pre_close as                     t6_pre_close,
            
            t7.exchange_type as                 t7_exchange_type,
            t7.market as                        t7_market,
            case when special.account_number is not null then special.account_number when special_1.account_number is not null then special_1.account_number else t7.account_number end as t7_account_number,
            t7.side as                          t7_side,
            t7.option_call_side as              t7_option_call_side,
            t7.option_put_side as               t7_option_put_side,
            t7.custodian_id as                  t7_custodian_id,
            t7.branch_id as                     t7_branch_id,
            t7.account_category as              t7_account_category,
            t7.wht_rate as                      t7_wht_rate
        from (
            select 
                balance_log_date,--等于ds
                client_id,
                account_owner_id,
                fund_account,
                balance_log_date,
                market,
                stock_code,
                exchange_type,
                money_type,
                currency,
                custodian_id,
                custodian_name,
                branch_id,
                branch_name,
                nvl(settle_quantity,0) as settle_quantity,
                nvl(settle_t1_quantity,0) as settle_t1_quantity,
                nvl(settle_t2_quantity,0) as settle_t2_quantity,
                nvl(settle_tn_quantity,0) as settle_tn_quantity,
                nvl(settle_overdue_quantity,0) as settle_overdue_quantity,
                nvl(settle_t1_quantity,0) + nvl(settle_t2_quantity,0) + nvl(settle_tn_quantity,0) + nvl(settle_overdue_quantity,0) as underdue,
                nvl(settle_quantity,0) + nvl(settle_t1_quantity,0) + nvl(settle_t2_quantity,0) + nvl(settle_tn_quantity,0) + nvl(settle_overdue_quantity,0) as net_holding
            from {dws}.{dws_sas_trd_branch_holding_detail_pat_jour_di}
            where ds = '{last_date}'
        ) t1
        left join (       
            select 
                init_date,--自然日
                client_id,
                account_owner_id,
                stock_account,
                stock_code,
                stock_type,
                exchange_type,
                money_type,
                last_price, --收盘价
                cost_price, --买入均价
                position_status, --证券多空状态 当position状态=1：做多 当position状态=2.为做空
                trade_platform,
                stock_status, --股票状态
                first_holding_date, --首次持仓日期
                last_holding_date, --最新持仓日期
                --nvl(init_margin_amount,0) as init_margin_amount, --初始保证金金额
                nvl(margin_init_amount,0) as init_margin_amount, --初始保证金金额
                nvl(current_quantity,0) as current_quantity,
                nvl(trade_freeze_balance_share,0) as trade_freeze_balance_share,
                nvl(other_freeze_balance_share,0) as other_freeze_balance_share,
                nvl(law_freeze_balance_share,0) as law_freeze_balance_share,
                nvl(inflated_share,0) as inflated_share,
                nvl(trade_freeze_balance_share,0) + nvl(other_freeze_balance_share,0) + nvl(law_freeze_balance_share,0) - nvl(inflated_share,0) as unavailability
            from {dws}.{dws_sas_ast_client_stock_inf_di}
            where ds = '{last_date}'
        ) t2
        on t1.client_id = t2.client_id
        and t1.fund_account = t2.stock_account
        and t1.exchange_type = t2.exchange_type
        and t1.currency = t2.money_type
        and t1.stock_code = t2.stock_code
        left join (      
            select 
                client_id,
                account_owner_id,
                fund_account,
                english_name,
                money_account_status, --账户状态
                money_account_category,
                owner_status, --客户状态 1：正常，2：冻结，3：挂失，4：销户，5：休眠
                wht_rate
            from {dws}.{dws_sas_pty_account_base_info_di} --每日全量
            where ds = '{last_date}'
        ) t3
        on t1.client_id = t3.client_id
        and t1.fund_account = t3.fund_account
        left join (
            select 
                client_id,
                member_id,
                hs_no,
                bss_id,
                name,
                account_owner_name,
                nationality_code --国籍地区 [CHN，HKG，MAC，TWN, DEU]
            from {dws}.{dws_sas_pty_user_info_df} --非分区表
        ) t4
        on t1.client_id = t4.client_id
        left join (
            select 
                stock_code,
                stock_type,
                exchange_type,
                linked_stock, --关联股票
                contract_size, --合约数量
                delivery_quantity, --交割数量
                money_type, --币种：1人民币，2港元，3美元
                product_type
            from {dim}.{dim_sa_pub_stock_basic_inf_df} --每日全量
            where ds = '{last_date}'
            and stock_type = 'OPTION'
        ) t5
        on t1.exchange_type = t5.exchange_type
        and t1.stock_code = t5.stock_code
        left join (
            select 
                trade_date,
                market_type,
                money_type,
                stock_code,
                last_price, --此处用于计算期权关联正股对应的收盘价
                pre_close
            from {dws}.{dws_sas_var_stock_price_inf_di}
            where ds = '{last_date}'
        ) t6
        on t5.exchange_type = t6.market_type 
        and t5.linked_stock = t6.stock_code
        left join (
            select 
                exchange_type,
                market,
                account_number,
                side,
                option_call_side,
                option_put_side,                
                custodian_id,
                branch_id,
                account_category,
                wht_rate
            from {dwd}.{dwd_sas_pty_fix_account_df}
            where status <> -99
            and side = 0 --期权
            and option_call_side >0 
            and option_put_side >0 
        ) t7
        on t3.money_account_category = t7.account_category
        and t1.exchange_type = t7.exchange_type
        and t1.branch_id = t7.branch_id
        and t1.custodian_id = t7.custodian_id
        and t3.wht_rate = t7.wht_rate
        left join (
        select 
           distinct market
           ,case when account_number is null then '' else account_number end as account_number
           ,account_category
           ,wht_rate
           ,base_money_account_id
           ,asset_account_id
           ,stock_type
           ,custodian_id
           ,branch_id
           ,stock_code
        from 
          sahm_dwd.dwd_sas_acc_fix_account_special_df
        where 
          status != -99
          AND side = 0
          AND option_call_side > 0
          AND option_put_side > 0
        ) special 
        on t3.money_account_category = special.account_category
          and t1.market = special.market
          and t1.branch_id = special.branch_id
          and t1.custodian_id = special.custodian_id
          and t3.wht_rate = special.wht_rate
          and t1.fund_account = special.base_money_account_id
          and t5.linked_stock = special.stock_code
        left join (
        select 
          distinct market
          ,case when account_number is null then '' else account_number end as account_number
          ,account_category
          ,wht_rate
          ,base_money_account_id
          ,asset_account_id
          ,stock_type
          ,custodian_id
          ,branch_id
        from 
          sahm_dwd.dwd_sas_acc_fix_account_special_df
        where 
          status != -99
          AND side = 0
          AND option_call_side > 0
          AND option_put_side > 0
          and stock_type = 8192 
          and (stock_code is null or stock_code = '')
        ) special_1
        on t3.money_account_category = special_1.account_category
          and t1.market = special_1.market
          and t1.branch_id = special_1.branch_id
          and t1.custodian_id = special_1.custodian_id
          and t3.wht_rate = special_1.wht_rate
          and t1.fund_account = special_1.base_money_account_id
        where t2.stock_type = '8192'
    """

    sql02 = f"""
        select 
            regexp_replace(reflect("java.util.UUID", "randomUUID"), "-", "") as report_uuid,
            t1.balance_log_date as report_date,
            t1.market as market,
            t1.stock_code as stock_code,
            t1.t2_last_price as market_price,
            --t1.client_id as client_id,
            t1.account_owner_id as client_id,
            t1.fund_account as fund_account,
            t1.t3_english_name as client_name,
            t1.t3_money_account_status as account_status,
            t1.t4_nationality_code as nationality,
            t1.t3_money_account_category as money_account_category,
            t1.money_type as money_type,
            t1.t2_position_status as position_status,
            t1.holding as holding,
            t1.underdue as underdue,
            t1.net_holding as net_holding,
            t1.t2_current_quantity as current_quantity,
            case when t1.t2_position_status = 1 then (
                                                        case when t1.t3_money_account_status = 2 then t1.net_holding 
                                                            else t1.t2_trade_freeze_balance_share+t1.t2_other_freeze_balance_share+t1.t2_law_freeze_balance_share-t1.t2_inflated_share
                                                        end
                                                     )
                    when t1.t2_position_status = 2 then 0
                    else 0
            end as unavailability,
            case when t1.t3_money_account_status = 2 then 0
                    when t1.t2_position_status = 1 then t1.net_holding - t1.t2_trade_freeze_balance_share - t1.t2_other_freeze_balance_share - t1.t2_law_freeze_balance_share + t1.t2_inflated_share
                    when t1.t2_position_status = 2 then t1.net_holding
                    else 0
            end as available,
            --(t1.net_holding * t1.t6_last_price * t1.t5_delivery_quantity) as notional_amount,
            --(t1.net_holding * t1.t2_last_price * t1.t5_delivery_quantity) as net_market_value,
            nvl(t1.net_holding * t1.t6_last_price * nvl(t1.t5_delivery_quantity,1),0) as notional_amount,
            nvl(t1.net_holding * t1.t2_last_price * nvl(t1.t5_delivery_quantity,1),0) as net_market_value,
            t1.custodian_name as custodian,
            t1.branch_name as sub_custodian,
            t1.t2_trade_platform as trade_platform,
            t1.t3_wht_rate as wht_rate,
            t1.t7_account_number as custodian_account_number,
            t1.t2_init_margin_amount as init_margin,
            --t2.gloss_amount * 1.00 / (t2.total_quantity * t1.t5_delivery_quantity) as average_cost,
            --(t2.gloss_amount * 1.00 / (t2.total_quantity * t1.t5_delivery_quantity) - t1.t2_last_price) * t1.t2_current_quantity * t1.t5_delivery_quantity as mtm_profit,  
            nvl(t2.gloss_amount * 1.00 / (t2.total_quantity * nvl(t1.t5_delivery_quantity,1)),0) as average_cost,
            nvl( (t1.t2_last_price - t2.gloss_amount * 1.00 / (t2.total_quantity * nvl(t1.t5_delivery_quantity,1)) ) * t1.t2_current_quantity * nvl(t1.t5_delivery_quantity,1),0) as mtm_profit,        
            'system' AS created_by,
            'system' as updated_by,
            current_timestamp() as created_time,
            current_timestamp() as updated_time,
            t1.t5_product_type as product_type,
            t1.balance_log_date as ds
        from tmp_01 t1 
        left join tmp_00 t2
        on t1.client_id = t2.client_id
        and t1.fund_account = t2.fund_account
        and t1.exchange_type = t2.exchange_type
        and t1.currency = t2.currency
        and t1.stock_code = t2.stock_code
        and t1.t2_position_status = t2.position_status
    """

    insert_sql = f"""
        insert overwrite table {ads}.{target_table}
        select * from tmp_02
    """


    ####==========================================================================Code===========================================================================================####

    # Create temporary view
    spark.sql(sql00).createOrReplaceTempView("tmp_00")
    spark.sql(sql01).createOrReplaceTempView("tmp_01")
    spark.sql(sql02).createOrReplaceTempView("tmp_02")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    spark.sql(insert_sql)


if __name__ == '__main__':
    main()



