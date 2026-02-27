#!/usr/bin/python
# -*- coding: utf-8 -*-
## **************************************************************************
# ** Program Name          : dws_sas_ast_trade_cost_detail_di.py
# ** Program Version       : V1.0.0
# ** Function Description  : dws层开发脚本
# ** Business Description  : 持仓成本收益流水表
# ** Parameter Description :
# ** Execution Frequency   : day
# ** Author                : @Byron
# ** Create Date           : 2025-03-07
# ** Data Source           :
# ** Log                   :
## **************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
# from pyspark.sql.functions import *
from pyspark.sql.functions import count
import sys
import datetime
from pyspark.sql import SparkSession, Row
from decimal import Decimal, ROUND_HALF_UP, getcontext
from pyspark.sql.types import DecimalType, IntegerType, StringType, StructType, StructField, LongType

# 设置Decimal上下文
getcontext().prec = 38

result_schema = StructType([
    StructField("asset_account_id", LongType(), True),
    StructField("id", StringType(), True),
    StructField("from_source_type", IntegerType(), True),
    StructField("type_no", IntegerType(), True),
    StructField("change_again", IntegerType(), True),
    StructField("is_first_open", IntegerType(), True),
    StructField("is_open", IntegerType(), True),
    StructField("bfo_current_share", DecimalType(32, 9), True),
    StructField("end_current_share", DecimalType(32, 9), True),
    StructField("group_id", StringType(), True),
    StructField("group_rk_new", IntegerType(), True),
    StructField("proceeds", DecimalType(38, 9), True),
    StructField("change", DecimalType(38, 9), True),
    StructField("current_cost", DecimalType(38, 9), True),
])


def safe_decimal_conversion(value, scale=9):
    try:
        if value is None:
            return Decimal(0).quantize(Decimal(10) ** -scale)
        if isinstance(value, (float, str)):
            return Decimal(value).quantize(Decimal(10) ** -scale)
        if isinstance(value, Decimal):
            return value.quantize(Decimal(10) ** -scale)
        return Decimal(value)
    except:
        return Decimal(0).quantize(Decimal(10) ** -scale)


def process_group(rows):
    rows_list = list(rows)
    if not rows_list:
        return []

    # 按group_rk排序
    sorted_rows = sorted(rows_list, key=lambda x: x.group_rk_new)

    # 获取当前分组的最小group_rk_new,min为python内置函数，注意不能引入spark min函数
    min_group_rk_new = min(row.group_rk_new for row in sorted_rows)
    # 分组首行previous初始值设置为0
    previous_cost = safe_decimal_conversion(0)
    previous_proceeds = safe_decimal_conversion(0)
    processed_rows = []

    for row in sorted_rows:
        row_dict = {
            'asset_account_id': int(row.asset_account_id),
            'id': str(row.id),
            'from_source_type': int(row.from_source_type),
            'type_no': int(row.type_no),
            'change_again': int(row.change_again),
            'is_first_open': int(row.is_first_open),
            'is_open': int(row.is_open),
            'bfo_current_share': safe_decimal_conversion(row.bfo_current_share, scale=9),
            'end_current_share': safe_decimal_conversion(row.end_current_share, scale=9),
            'group_id': str(row.group_id),
            'group_rk_new': int(row.group_rk_new),
            'proceeds': safe_decimal_conversion(row.proceeds, scale=9),
            'change': safe_decimal_conversion(row.change, scale=9),
            'current_cost': safe_decimal_conversion(row.current_cost, scale=9)
        }
        # 对于非组内首条数据
        if row_dict['group_rk_new'] != min_group_rk_new:
            # 计算proceeds
            type_no = row_dict['type_no']
            if type_no == 1 and row_dict['change_again'] == 1:
                proceeds = previous_cost
            elif type_no == 2:
                proceeds = -previous_proceeds
            elif type_no == 3:
                proceeds = safe_decimal_conversion(0)
            else:
                proceeds = row_dict['proceeds']

            # 计算change
            from_source_type = row_dict['from_source_type']
            if from_source_type == 65:
                change = -proceeds
            elif from_source_type in [55, 45] and row_dict['is_open'] == 1:
                # 权益供股流水金额不需要取值旧成本基础
                if type_no == 1 and row_dict['change_again'] == 1:
                    change = previous_cost
                elif type_no == 2:
                    change = previous_proceeds
                elif type_no == 3:
                    change = safe_decimal_conversion(0)
                else:
                    change = row_dict['change']
            elif row_dict['is_open'] == 0 and row_dict['change_again'] == 1:
                bfo = row_dict['bfo_current_share']
                end = row_dict['end_current_share']
                if bfo == 0:
                    change = - previous_cost
                else:
                    temp = (previous_cost * end / bfo)
                    change = temp.quantize(Decimal('0.00'), rounding=ROUND_HALF_UP) - previous_cost
            else:
                change = row_dict['change']

            # 计算current_cost
            if row_dict['is_first_open'] == 1 or row_dict['type_no'] == 1 or row_dict['type_no'] == 2:
                current_cost = change
            else:
                current_cost = previous_cost + change
        else:
            proceeds = row_dict['proceeds']
            change = row_dict['change']
            current_cost = row_dict['current_cost']

        # 更新行数据
        row_dict.update({
            'proceeds': proceeds,
            'change': change,
            'current_cost': current_cost
        })

        # 创建新行
        processed_rows.append(Row(
            asset_account_id=int(row_dict['asset_account_id']),
            id=str(row_dict['id']),
            from_source_type=int(row_dict['from_source_type']),
            type_no=int(row_dict['type_no']),
            change_again=int(row_dict['change_again']),
            is_first_open=int(row_dict['is_first_open']),
            is_open=int(row_dict['is_open']),
            bfo_current_share=row_dict['bfo_current_share'],
            end_current_share=row_dict['end_current_share'],
            group_id=str(row_dict['group_id']),
            group_rk_new=int(row_dict['group_rk_new']),
            proceeds=row_dict['proceeds'],
            change=row_dict['change'],
            current_cost=row_dict['current_cost']
        ))

        # 更新前值状态
        previous_cost = current_cost
        previous_proceeds = proceeds

    return processed_rows


def calculate_cost(spark, df):
    decimal_cols = ['bfo_current_share', 'end_current_share', 'proceeds', 'change', 'current_cost']
    for col in decimal_cols:
        df = df.withColumn(col, df[col].cast(DecimalType(38, 9)))

    # 重新分区并处理
    processed_rdd = (
        df.rdd
        .map(lambda x: ((x.asset_account_id, x.group_id), x))
        .groupByKey()
        .flatMapValues(process_group)
        .values()
    )

    return spark.createDataFrame(processed_rdd, schema=result_schema)


# 换股业务数据合并分组
def merged_map(spark, df):
    merged_arrays = []
    columns = df.columns
    if len(columns) != 1:
        raise ValueError("related_sql查询结果只能有一个字段且为array<string>类型!!!!!")
    group_set = columns[0]

    for row in df.collect():
        array_to_merge = row[group_set]
        merged = False

        # 使用一个新的列表来存储合并后的结果
        new_merged_arrays = []

        for merged_array in merged_arrays:
            if set(array_to_merge).intersection(merged_array):
                # 合并交集
                array_to_merge = list(set(array_to_merge + merged_array))
                merged = True
            else:
                new_merged_arrays.append(merged_array)

        # 添加合并后的数组
        new_merged_arrays.append(array_to_merge)
        merged_arrays = new_merged_arrays

    result_df = spark.createDataFrame([(array,) for array in merged_arrays], [group_set])
    if result_df.count() != 0:
        return result_df


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_ast_trade_cost_detail_di").enableHiveSupport().getOrCreate()
    ####====================================================================== Parameter ===================================================================================================####

    # User-defined  variable

    in_date = str(sys.argv[1])
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    dim = 'sahm_dim'

    dws_sas_ast_trade_cost_detail_di = 'dws_sas_ast_trade_cost_detail_di'

    dwd_sa_ast_holding_cost_log_di = 'dwd_sa_ast_holding_cost_log_di'
    dwd_sas_trd_all_security_success_entrust_di = 'dwd_sas_trd_all_security_success_entrust_di'
    dwd_sas_trd_us_security_success_entrust_di = 'dwd_sas_trd_us_security_success_entrust_di'
    dwd_sas_acc_base_money_account_di = 'dwd_sas_acc_base_money_account_di'
    dwd_sas_trd_trade_view_for_app_di = 'dwd_sas_trd_trade_view_for_app_di'
    dwd_sas_trd_stock_trade_order_df = 'dwd_sas_trd_stock_trade_order_df'
    dwd_sas_trd_us_trade_order_df = 'dwd_sas_trd_us_trade_order_df'
    dws_sas_pty_user_info_df = 'sahm_dws.dws_sas_pty_user_info_df'
    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'
    last_trade_date = spark.sql(
        f"""select max(trade_date) as last_trade_date from {dim}.{dim_sa_pub_trade_date_df} where trade_date< '{in_date}' and sa_trade_status <> '0'""").select(
        "last_trade_date").rdd.max()[0]
    last_balance_date = spark.sql(
        f"""select max(trade_date) as last_balance_date from {dim}.{dim_sa_pub_trade_date_df} where trade_date< '{in_date}' and (sa_trade_status <> '0' or us_trade_status <> '0')""").select(
        "last_balance_date").rdd.max()[0]
    curr_date_cnt = spark.sql(
        f"""select count(1) as curr_date_cnt from {dwd}.{dwd_sa_ast_holding_cost_log_di} where ds= '{in_date}' """).select(
        "curr_date_cnt").rdd.max()[0]
    rectify_status = spark.sql(f"""
        select case when count(1)>1 then 1 else 0 end  as rectify_status
        from {dwd}.{dwd_sas_trd_trade_view_for_app_di}
        where ds=(select max(trade_date) as last_trade_date
        from {dim}.{dim_sa_pub_trade_date_df}
        where trade_date< '{in_date}'
        and sa_trade_status <> '0')
        and status=7
        """).select("rectify_status").rdd.max()[0]
    # 美股需要重跑前一个营业日.例：美股周五交易流水表记录在周日营业日（沙股交易日）,美股清算是在周一。周日dws跑数美股数据无法获取清算费用和订单数据,需要重跑周日数据
    # 沙股成交纠正需要重跑前一个沙股交易日,last_trade_date<=last_balance_date
    if len(sys.argv) > 2 and not sys.argv[2].isdigit():
        start_date = in_date
        end_date = str(sys.argv[2])
        date_list = [in_date]
    else:
        if curr_date_cnt == 0:
            start_date = in_date
            end_date = in_date
            date_list = []
        # date_list = [last_trade_date, in_date]
        elif rectify_status == 1:
            start_date = last_trade_date
            end_date = in_date
            date_list = [last_trade_date, in_date]
        else:
            start_date = last_balance_date
            end_date = in_date
            date_list = [last_balance_date, in_date]

    if not date_list:
        print("非跑数日,跳过!!!!!")
        return
    # 轮询list日期之间数据
    print("跑数区间 FROM" + f"start_date:{start_date}" + f"  To endDate:{end_date}")
    # 减券流水价获取,减券流水类型19、49、57、86、433、434;
    dwd_sa_ast_holding_cost_log_di_price = f"""
        SELECT   hcl.ds
                ,hcl.id
                ,hcl.fund_account
                ,hcl.exchange_type
                ,hcl.from_source_id
                ,hcl.from_source_id_new
                ,hcl.from_source_sub_id
                ,hcl.from_source_type
                ,hcl.asset_account_id
                ,hcl.stock_code
                ,hcl.transfer_biz_type
                ,hcl.operate_type
                ,hcl.add_share
                ,hcl.price
                ,hcl.fee
                ,hcl.bfo_current_share
                ,hcl.bfo_avg_cost_price
                ,hcl.bfo_avg_cost_price_with_fee
                ,hcl.end_current_share
                ,hcl.end_avg_cost_price
                ,hcl.end_avg_cost_price_with_fee
                -- 转股等股票变更的无法获取到,当前需求也无需获取.目标：保证减券流水类型获取
                ,coalesce(hcl.last_end_price_with_fee,hcl01.end_avg_cost_price_with_fee) as last_end_price_with_fee
                ,hcl.first_rn
                ,hcl.occur_time
                ,hcl.order_id     as up_order_id-- 上游排序id,非订单号
                ,hcl.status
                ,hcl.features
                ,hcl.create_time
                ,hcl.update_time
                ,hcl.create_by
                ,hcl.update_by
                ,hcl.contract_size
                ,hcl.market
                ,hcl.balance_log_date
                ,hcl.trade_date
                ,hcl.fix_amount
                ,hcl.entrust_full_qty
                ,hcl.last_send_time
                ,hcl.load_time
                ,hcl.source_sys_ident
                ,hcl.source_inst
                ,hcl.source_eng_tab_name
        FROM 
        (
        SELECT   ds
                ,id
                ,fund_account
                ,exchange_type
                ,from_source_id
                ,from_source_sub_id
                ,from_source_type
                ,asset_account_id
                ,stock_code
                ,transfer_biz_type
                ,operate_type
                ,add_share
                ,price
                ,fee
                ,bfo_current_share
                ,bfo_avg_cost_price
                ,bfo_avg_cost_price_with_fee
                ,end_current_share
                ,end_avg_cost_price
                ,end_avg_cost_price_with_fee
                -- 转股等股票变更的无法获取到,当前需求也无需获取.目标：保证减券流水类型获取
                ,lag(end_avg_cost_price_with_fee,1) over(partition by asset_account_id,stock_code order by occur_time,order_id) as last_end_price_with_fee
                ,ROW_NUMBER() OVER(PARTITION BY asset_account_id,stock_code ORDER BY occur_time,order_id) AS first_rn
                ,case when from_source_type=45 and transfer_biz_type in (103,104) then substr(from_source_sub_id,1,length(from_source_sub_id)-3)
                    else from_source_id end as from_source_id_new
                ,case when transfer_biz_type in (19,49,57,86,433,434) then 1 else 0 end as need_last_price
                ,occur_time
                ,order_id     -- 上游排序id,非订单号
                ,status
                ,features
                ,create_time
                ,update_time
                ,create_by
                ,update_by
                ,contract_size
                ,market
                ,balance_log_date
                ,trade_date
                ,fix_amount
                ,entrust_full_qty
                ,last_send_time
                ,load_time
                ,source_sys_ident
                ,source_inst
                ,source_eng_tab_name
        FROM {dwd}.{dwd_sa_ast_holding_cost_log_di} 
        WHERE ds >= '{start_date}'
        AND ds <= '{end_date}'
        AND status <> -99
        ) hcl
        left join
        (
            select
                asset_account_id,stock_code,max(occur_time) as max_occur_time,max(ds) as max_ds
            from {dwd}.{dwd_sa_ast_holding_cost_log_di}
            where ds<'{start_date}'
            group by asset_account_id,stock_code
        ) mcl
        on  hcl.asset_account_id=mcl.asset_account_id  and hcl.stock_code=mcl.stock_code 
            and hcl.first_rn=1 and hcl.need_last_price=1
        left join 
        (
            select
                asset_account_id
                ,stock_code
                ,occur_time
                ,from_source_id
                ,from_source_type
                ,from_source_sub_id
                ,end_avg_cost_price_with_fee
                ,ds
                ,ROW_NUMBER() OVER (PARTITION BY ds,asset_account_id,stock_code ORDER BY occur_time DESC,order_id DESC) AS rn
            from {dwd}.{dwd_sa_ast_holding_cost_log_di}
            where ds<'{start_date}'
        )  hcl01
        on mcl.asset_account_id=hcl01.asset_account_id and mcl.stock_code=hcl01.stock_code 
        and mcl.max_ds=hcl01.ds and hcl01.rn=1
    """
    # 穿仓标记;公司行动中的派息不参与成本基础计算(from_source_type=55 and transfer_biz_type=0)
    dwd_sa_ast_holding_cost_log_di_00 = f"""
    WITH all_data AS
    (   -- is_wearing是否穿仓
        SELECT  t01.ds
                ,t01.id
                ,t01.fund_account
                ,t01.exchange_type
                ,t01.from_source_id
                ,t01.from_source_id_new
                ,t01.from_source_sub_id
                ,t01.from_source_type
                ,t01.asset_account_id
                ,t01.stock_code
                ,t01.transfer_biz_type
                ,t01.operate_type
                ,t01.add_share
                ,t01.price
                ,t01.fee
                ,t01.bfo_current_share
                ,t01.bfo_avg_cost_price
                ,t01.bfo_avg_cost_price_with_fee
                ,t01.end_current_share
                ,t01.end_avg_cost_price
                ,t01.end_avg_cost_price_with_fee
                ,t01.last_end_price_with_fee
                ,t01.occur_time
                ,t01.up_order_id    -- 排序id
                ,t01.status
                ,t01.features
                ,t01.create_time
                ,t01.update_time
                ,t01.create_by
                ,t01.update_by
                ,t01.contract_size
                ,t01.market
                ,t01.balance_log_date
                ,t01.trade_date
                ,t01.fix_amount
                ,t01.entrust_full_qty
                ,t01.last_send_time
                ,t01.load_time
                ,t01.source_sys_ident
                ,t01.source_inst
                ,t01.source_eng_tab_name
                ,coalesce(scc.stock_cnt,0) as stock_cnt
                -- 交易买卖穿仓 or 证券存入取出穿仓
                ,CASE WHEN t01.from_source_type in (65, 75) AND (t01.bfo_current_share + t01.add_share) * t01.bfo_current_share < 0 THEN 1  
                    ELSE 0 END AS is_wearing
                ,case when t01.exchange_type='P'  then ust.order_id  when t01.exchange_type='SA' then sat.order_id end as order_id
                -- 订单状态只能记录0和其它结束状态;订单表订单状态为结束状态时,trade_date记录的是最后一次交易日期
                ,case when t01.exchange_type='P'  then IF(ust.trade_date<uto.trade_date,0,uto.order_status)  when t01.exchange_type='SA' then if(sat.trade_date<sto.trade_date,0,sto.order_status) end as order_status
                ,case when t01.exchange_type='P'  then ust.trade_view_id  when t01.exchange_type='SA' then sat.trade_view_id end as sequence_no
                ,case when t01.exchange_type='P'  then ust.entrust_side  when t01.exchange_type='SA' then sat.entrust_side end as entrust_bs
                ,case when t01.exchange_type='SA' then sat.entrust_type end as entrust_type
                ,case when t01.exchange_type='P'  then ust.entrust_way  when t01.exchange_type='SA' then sat.entrust_way end as entrust_way
                -- 期权行权不做清算，获取不到对应费用和行权标识数据
                ,case when t01.exchange_type='P'  and ust.flag_bit & (2+4+8) in (2,4,8) then 1 
                    when t01.exchange_type='P'  and ust.flag_bit is null and length(t01.stock_code)=21 then 1
                    else 0 end as assignment_type
                ,case when t01.exchange_type='P'  then ust.flag_bit else 0 end as flag_bit
                -- 兜底,优先获取清算费用,其次流水表费用.非交易类型该值等同于其fee费用(保证正常情况下费用都为正数)
                ,case when t01.add_share>=0 then coalesce(tvfd.settle_amount- tvfd.gloss_amount,t02.fee,t01.fee,0) 
                    else coalesce(tvfd.gloss_amount - tvfd.settle_amount,t02.fee,t01.fee,0) end as entrust_fee
        FROM dwd_sa_ast_holding_cost_log_di_price t01
        left join 
        (
            select
                ds
                ,from_source_id
                ,sum(fee) as fee
            from {dwd}.{dwd_sa_ast_holding_cost_log_di}
            WHERE ds >= '{start_date}'
            AND ds <= '{end_date}'
            AND status <> -99
            and from_source_type = 85
            group by ds,from_source_id
        ) t02 
        on t01.ds=t02.ds and t01.from_source_id=t02.from_source_id and t01.from_source_type=75
        left join
        (
                SELECT 
                    ds,
                    trade_date,
                    from_source_id, 
                    exchange_type, 
                    order_id, 
                    order_status, 
                    trade_view_id, 
                    entrust_side, 
                    entrust_type, 
                    entrust_way
                FROM {dwd}.{dwd_sas_trd_all_security_success_entrust_di}
                WHERE ds >= '{start_date}'
                AND ds <= '{end_date}'
                AND status = 1
        ) sat
        on t01.ds=sat.ds and t01.from_source_sub_id=sat.from_source_id and t01.exchange_type=sat.exchange_type 
        and t01.from_source_type=75
        left join {dwd}.{dwd_sas_trd_stock_trade_order_df} sto 
        on sat.order_id=sto.id
        left join 
        (
            SELECT 
                replace(trade_date, '-', '') as trade_date_ds, 
                trade_date,
                from_source_id, 
                order_id, 
                order_status, 
                trade_view_id, 
                entrust_side, 
                entrust_way, 
                flag_bit,
                ds
            FROM {dwd}.{dwd_sas_trd_us_security_success_entrust_di}
            WHERE ds >= date_sub('{start_date}',20)
            AND ds <= date_add('{end_date}',20)
            and status = 1
        ) ust
        on t01.trade_date=ust.trade_date_ds and t01.from_source_sub_id=ust.from_source_id and t01.exchange_type='P'
        and t01.from_source_type=75
        left join {dwd}.{dwd_sas_trd_us_trade_order_df} uto 
        on ust.order_id=uto.id
        left join 
        (
            SELECT
                id
                ,settle_amount
                ,gloss_amount
                ,date_format(trade_date,'yyyyMMdd') as trade_date
            FROM  {dwd}.{dwd_sas_trd_trade_view_for_app_di}
            WHERE ds >= date_sub('{start_date}',20) AND ds <= date_add('{end_date}',20) and status in (1,5)
        ) tvfd
        on ((t01.trade_date=tvfd.trade_date and coalesce(sat.trade_view_id,ust.trade_view_id)=tvfd.id))
        left join 
        (
            select ds,asset_account_id,from_source_type,from_source_id_new,count(distinct stock_code) as stock_cnt
            from dwd_sa_ast_holding_cost_log_di_price
            group by ds,asset_account_id,from_source_type,from_source_id_new
        ) scc
        on t01.ds=scc.ds and t01.asset_account_id=scc.asset_account_id 
        and t01.from_source_type=scc.from_source_type and t01.from_source_id_new=scc.from_source_id_new
        where t01.from_source_type <> 85 AND !(t01.from_source_type=55 and t01.transfer_biz_type=0)
    )  
        -- is_first_open 是否阶段首次开仓标识,对穿仓中的加减券费用拆分
        SELECT
            ds
            ,id
            ,fund_account
            ,exchange_type
            ,from_source_id
            ,from_source_id_new
            ,from_source_sub_id
            ,from_source_type
            ,asset_account_id
            ,stock_code
            ,transfer_biz_type
            ,operate_type
            ,add_share_new          as add_share
            ,price
            ,fee_new                as fee
            ,bfo_current_share_new  as bfo_current_share
            ,bfo_avg_cost_price
            ,bfo_avg_cost_price_with_fee
            ,end_current_share_new as end_current_share
            ,end_avg_cost_price
            ,end_avg_cost_price_with_fee
            ,last_end_price_with_fee
            ,occur_time
            ,up_order_id
            ,status
            ,features
            ,create_time
            ,update_time
            ,create_by
            ,update_by
            ,contract_size
            ,market
            ,balance_log_date
            ,trade_date
            ,fix_amount
            ,entrust_full_qty
            ,last_send_time
            ,load_time
            ,source_sys_ident
            ,source_inst
            ,source_eng_tab_name
            ,stock_cnt
            ,is_wearing
            ,is_first_open_init as is_first_open
            -- 公司行动中transfer_biz_type in (27,104)等为换股的业务，是否首次开仓需取正常值,其余为0。
            ,case when from_source_type in (45,55)  then IF(stock_cnt=2 and is_first_open_init=1,1,0)  else is_first_open_init end as is_first_open_new
            ,order_id
            ,order_status
            ,sequence_no
            ,entrust_bs
            ,entrust_type
            ,entrust_way
            ,assignment_type
            ,flag_bit
            ,entrust_fee
        from
        (
            SELECT  w1.ds
                ,w1.id
                ,w1.fund_account
                ,w1.exchange_type
                ,w1.from_source_id
                ,w1.from_source_id_new
                ,w1.from_source_sub_id
                ,w1.from_source_type
                ,w1.asset_account_id
                ,w1.stock_code
                ,w1.transfer_biz_type
                ,w1.operate_type
                ,cast(-w1.bfo_current_share as decimal(32,9)) AS add_share_new
                ,w1.price
                ,CASE WHEN w1.from_source_type = 65 THEN cast(ROUND(w1.fee * ABS(w1.bfo_current_share) / ABS(w1.end_current_share - w1.bfo_current_share),2) as decimal(32,9))  
                        ELSE cast(w1.fee as decimal(32,9)) END AS fee_new
                ,w1.bfo_current_share as bfo_current_share_new
                ,w1.bfo_avg_cost_price
                ,w1.bfo_avg_cost_price_with_fee
                ,cast(0 as decimal(32,9))    AS end_current_share_new
                ,w1.end_avg_cost_price
                ,w1.end_avg_cost_price_with_fee
                ,w1.last_end_price_with_fee
                ,w1.occur_time
                ,w1.up_order_id
                ,w1.status
                ,w1.features
                ,w1.create_time
                ,w1.update_time
                ,w1.create_by
                ,w1.update_by
                ,w1.contract_size
                ,w1.market
                ,w1.balance_log_date
                ,w1.trade_date
                ,w1.fix_amount
                ,w1.entrust_full_qty
                ,w1.last_send_time
                ,w1.load_time
                ,w1.source_sys_ident
                ,w1.source_inst
                ,w1.source_eng_tab_name
                ,w1.stock_cnt
                ,w1.is_wearing
                ,cast(0 as int)   AS is_first_open_init
                ,w1.order_id
                ,w1.order_status
                ,w1.sequence_no
                ,w1.entrust_bs
                ,w1.entrust_type
                ,w1.entrust_way
                ,w1.assignment_type
                ,w1.flag_bit
                ,w1.entrust_fee
            FROM all_data w1
            WHERE w1.is_wearing = 1 
        UNION ALL
            SELECT  w2.ds
                    ,w2.id
                    ,w2.fund_account
                    ,w2.exchange_type
                    ,w2.from_source_id
                    ,w2.from_source_id_new
                    ,w2.from_source_sub_id
                    ,w2.from_source_type
                    ,w2.asset_account_id
                    ,w2.stock_code
                    ,w2.transfer_biz_type
                    ,w2.operate_type
                    ,cast(w2.end_current_share as decimal(32,9)) AS add_share_new
                    ,w2.price
                    ,CASE WHEN w2.from_source_type = 65 THEN cast(w2.fee - ROUND(w2.fee * ABS(w2.bfo_current_share) / ABS(w2.end_current_share - w2.bfo_current_share),2) as decimal(32,9))  
                            ELSE cast(w2.fee as decimal(32,9)) END AS fee_new
                    ,cast(0 as decimal(32,9)) as bfo_current_share_new
                    ,w2.bfo_avg_cost_price
                    ,w2.bfo_avg_cost_price_with_fee
                    ,w2.end_current_share as send_current_share_new
                    ,w2.end_avg_cost_price
                    ,w2.end_avg_cost_price_with_fee
                    ,w2.last_end_price_with_fee
                    ,w2.occur_time
                    ,w2.up_order_id
                    ,w2.status
                    ,w2.features
                    ,w2.create_time
                    ,w2.update_time
                    ,w2.create_by
                    ,w2.update_by
                    ,w2.contract_size
                    ,w2.market
                    ,w2.balance_log_date
                    ,w2.trade_date
                    ,w2.fix_amount
                    ,w2.entrust_full_qty
                    ,w2.last_send_time
                    ,w2.load_time
                    ,w2.source_sys_ident
                    ,w2.source_inst
                    ,w2.source_eng_tab_name
                    ,w2.stock_cnt
                    ,w2.is_wearing
                    ,cast(1 as int)   AS is_first_open_init
                    ,w2.order_id
                    ,w2.order_status
                    ,w2.sequence_no
                    ,w2.entrust_bs
                    ,w2.entrust_type
                    ,w2.entrust_way
                    ,w2.assignment_type
                    ,w2.flag_bit
                    ,w2.entrust_fee
            FROM all_data w2
            WHERE w2.is_wearing = 1
        UNION ALL
            SELECT  w3.ds
                ,w3.id
                ,w3.fund_account
                ,w3.exchange_type
                ,w3.from_source_id
                ,w3.from_source_id_new
                ,w3.from_source_sub_id
                ,w3.from_source_type
                ,w3.asset_account_id
                ,w3.stock_code
                ,w3.transfer_biz_type
                ,w3.operate_type
                ,cast(w3.add_share as decimal(32,9)) AS add_share_new
                ,w3.price
                ,cast(w3.fee as decimal(32,9))  AS fee_new
                ,cast(bfo_current_share as decimal(32,9)) as bfo_current_share_new
                ,w3.bfo_avg_cost_price
                ,w3.bfo_avg_cost_price_with_fee
                ,cast(end_current_share as decimal(32,9))    AS end_current_share_new
                ,w3.end_avg_cost_price
                ,w3.end_avg_cost_price_with_fee
                ,w3.last_end_price_with_fee
                ,w3.occur_time
                ,w3.up_order_id
                ,w3.status
                ,w3.features
                ,w3.create_time
                ,w3.update_time
                ,w3.create_by
                ,w3.update_by
                ,w3.contract_size
                ,w3.market
                ,w3.balance_log_date
                ,w3.trade_date
                ,w3.fix_amount
                ,w3.entrust_full_qty
                ,w3.last_send_time
                ,w3.load_time
                ,w3.source_sys_ident
                ,w3.source_inst
                ,w3.source_eng_tab_name
                ,w3.stock_cnt
                ,w3.is_wearing
                ,CASE WHEN w3.bfo_current_share = 0 and w3.from_source_type<>1 THEN cast(1 as int) ELSE cast(0 as int) END AS is_first_open_init
                ,w3.order_id
                ,w3.order_status
                ,w3.sequence_no
                ,w3.entrust_bs
                ,w3.entrust_type
                ,w3.entrust_way
                ,w3.assignment_type
                ,w3.flag_bit
                ,w3.entrust_fee
            FROM all_data w3
            WHERE w3.is_wearing = 0
        )wt
    """
    dwd_sa_ast_holding_cost_log_di_01 = f"""
    with sort_data as 
    (
        SELECT  s1.ds
            ,s1.id
            ,s1.fund_account
            ,s1.exchange_type
            ,s1.from_source_id
            ,s1.from_source_id_new
            ,s1.from_source_sub_id
            ,s1.from_source_type
            ,s1.asset_account_id
            ,s1.stock_code
            ,s1.transfer_biz_type
            ,s1.operate_type
            ,s1.add_share
            ,s1.price
            ,s1.fee
            ,s1.bfo_current_share
            ,s1.bfo_avg_cost_price
            ,s1.bfo_avg_cost_price_with_fee
            ,s1.end_current_share
            ,s1.end_avg_cost_price
            ,s1.end_avg_cost_price_with_fee
            ,s1.last_end_price_with_fee
            ,s1.occur_time
            ,s1.up_order_id
            ,s1.status
            ,s1.features
            ,s1.create_time
            ,s1.update_time
            ,s1.create_by
            ,s1.update_by
            ,s1.contract_size
            ,s1.market
            ,s1.balance_log_date
            ,s1.trade_date
            ,s1.fix_amount
            ,s1.entrust_full_qty
            ,s1.last_send_time
            ,s1.load_time
            ,s1.source_sys_ident
            ,s1.source_inst
            ,s1.source_eng_tab_name
            ,s1.stock_cnt
            ,s1.is_wearing
            ,s1.is_first_open
            ,s1.is_first_open_new
            ,s1.order_id
            ,s1.order_status
            ,s1.sequence_no
            ,s1.entrust_bs
            ,s1.entrust_type
            ,s1.entrust_way
            ,s1.assignment_type
            ,s1.flag_bit
            ,s1.entrust_fee
            -- 对于拆分数据排序order by occur_time,is_first_open,开仓类型排序在后;(期权调整业务有应当在同一营业日处理)
            ,ROW_NUMBER() OVER(PARTITION BY s1.asset_account_id, s1.stock_code ORDER BY s1.occur_time,s1.up_order_id,s1.is_first_open ASC) AS search_first_rn
            ,ROW_NUMBER() OVER(PARTITION BY s1.asset_account_id, s1.from_source_type, s1.from_source_id ORDER BY s1.from_source_sub_id ASC) AS rn
            ,ROW_NUMBER() OVER(PARTITION BY s1.ds, s1.asset_account_id, s1.from_source_type, s1.from_source_id ORDER BY s1.occur_time,s1.up_order_id, s1.is_first_open) AS entrust_rn
            ,COUNT(1) OVER(PARTITION BY s1.ds, s1.asset_account_id, s1.from_source_type, s1.from_source_id) AS entrust_cnt
            ,SUM(ABS(s1.add_share)) OVER(PARTITION BY s1.ds, s1.asset_account_id, s1.from_source_id) AS entrust_qty
        FROM dwd_sa_ast_holding_cost_log_di_00 s1
        WHERE s1.from_source_type <> 85
    ),fee_summary as
    (-- 交易费用除最后一笔成交总委托费用sum_fee_non_last处理
            select
                a.ds,a.exchange_type,a.from_source_id
                ,sum(round(a.entrust_fee*abs(a.add_share)/a.entrust_qty,2)) as sum_fee_non_last
            from sort_data a
            where a.from_source_type=75 and a.entrust_rn<a.entrust_cnt
            group by a.ds,a.exchange_type,a.from_source_id
    ),dwd_sa_ast_holding_cost_log_di_tmp_01 as 
    (
        SELECT   sd.ds
                ,sd.id
                ,sd.fund_account
                ,sd.exchange_type
                ,sd.from_source_id
                ,sd.from_source_id_new
                ,sd.from_source_sub_id
                ,sd.from_source_type
                ,sd.asset_account_id
                ,sd.stock_code
                ,sd.transfer_biz_type
                ,sd.operate_type
                ,sd.add_share
                ,sd.price
                ,case when sd.from_source_type<>75 then sd.fee
                    when sd.entrust_rn<sd.entrust_cnt then round(sd.entrust_fee*abs(sd.add_share)/sd.entrust_qty,2)
                    else sd.entrust_fee - coalesce(ml.sum_fee_non_last,0) end as fee
                ,sd.bfo_current_share
                ,sd.bfo_avg_cost_price
                ,sd.bfo_avg_cost_price_with_fee
                ,sd.end_current_share
                ,sd.end_avg_cost_price
                ,sd.end_avg_cost_price_with_fee
                ,sd.last_end_price_with_fee
                ,sd.occur_time
                ,sd.up_order_id
                ,sd.status
                ,sd.features
                ,sd.create_time
                ,sd.update_time
                ,sd.create_by
                ,sd.update_by
                ,sd.contract_size
                ,sd.market
                ,sd.balance_log_date
                ,sd.trade_date
                ,sd.fix_amount
                ,sd.entrust_full_qty
                ,sd.last_send_time
                ,sd.load_time
                ,sd.source_sys_ident
                ,sd.source_inst
                ,sd.source_eng_tab_name
                ,sd.stock_cnt
                ,sd.is_wearing
                ,sd.is_first_open
                ,sd.is_first_open_new
                ,sd.order_id
                ,sd.order_status
                ,sd.sequence_no
                ,sd.entrust_bs
                ,sd.entrust_type
                ,sd.entrust_way
                ,sd.assignment_type
                ,sd.flag_bit
                ,sd.entrust_fee
                -- 非交易的首次开仓应该视为非首次,除了换股和期权调整，否则无法分在同一组获取前一流水金额
                ,sum(sd.is_first_open_new) over(PARTITION BY sd.asset_account_id,sd.stock_code ORDER BY sd.occur_time,sd.up_order_id,sd.is_first_open ASC) as group_id
                ,case when sd.bfo_current_share*sd.add_share>=0 then 1 else 0 end as is_open  -- 1开仓,0平仓
                ,sd.search_first_rn
                ,sd.rn
                ,sd.entrust_rn
                -- transfer_biz_type 27换股,52合股,53拆股,28为换股合股拆股前的业务数据
                ,case 
                    when sd.search_first_rn=1 then if(sd.stock_cnt=2 and (sd.rn>1 or (sd.from_source_type=45 and sd.transfer_biz_type=104)),0,1)
                    else 0 end as need_last
        from sort_data sd 
        left join fee_summary ml on sd.ds=ml.ds and sd.exchange_type=ml.exchange_type and sd.from_source_id=ml.from_source_id
    )
    SELECT   tmp01.ds
            ,tmp01.id
            ,tmp01.fund_account
            ,tmp01.exchange_type
            ,tmp01.from_source_id
            ,tmp01.from_source_id_new
            ,tmp01.from_source_sub_id
            ,tmp01.from_source_type
            ,tmp01.asset_account_id
            ,tmp01.stock_code
            ,tmp01.transfer_biz_type
            ,tmp01.operate_type
            ,tmp01.add_share            as add_share01
            ,tmp01.price
            ,tmp01.entrust_fee
            ,tmp01.fee                  as fee01
            ,tmp01.bfo_current_share    as bfo_current_share01
            ,tmp01.bfo_avg_cost_price
            ,tmp01.bfo_avg_cost_price_with_fee
            ,tmp01.end_current_share    as end_current_share01
            ,tmp01.end_avg_cost_price
            ,tmp01.end_avg_cost_price_with_fee
            ,tmp01.last_end_price_with_fee
            ,tmp01.occur_time
            ,tmp01.up_order_id
            ,tmp01.status
            ,tmp01.features
            ,tmp01.create_time
            ,tmp01.update_time
            ,tmp01.create_by
            ,tmp01.update_by
            ,tmp01.contract_size
            ,tmp01.market
            ,tmp01.balance_log_date
            ,tmp01.trade_date
            ,tmp01.fix_amount
            ,tmp01.entrust_full_qty
            ,tmp01.last_send_time
            ,tmp01.load_time
            ,tmp01.source_sys_ident
            ,tmp01.source_inst
            ,tmp01.source_eng_tab_name
            ,tmp01.stock_cnt
            ,tmp01.is_wearing
            ,tmp01.is_first_open    as is_first_open01
            ,tmp01.order_id
            ,tmp01.order_status
            ,tmp01.sequence_no
            ,tmp01.entrust_bs
            ,tmp01.entrust_type
            ,tmp01.entrust_way
            ,tmp01.assignment_type
            ,tmp01.flag_bit
            ,tmp01.need_last
            ,tmp01.group_id
            ,tmp01.is_open
            ,row_number() over(PARTITION BY tmp01.asset_account_id,tmp01.stock_code,tmp01.group_id ORDER BY tmp01.occur_time,tmp01.up_order_id,tmp01.is_first_open ASC) as group_rk
            ,tmp01.search_first_rn
            ,tmp01.rn
            ,tmp01.entrust_rn
            ,abs(tmp01.add_share*tmp01.price*tmp01.contract_size) as amount
            /* 
                from_source_type=交易75,加减券65,公司行动55,期权调整45;transfer_biz_type=28公司行动-合股拆股换股老代码清理,103期权调整-旧期权代码持仓清仓
                流水金额计算:
                1.交易数据和加减券直接公式计算(期权contract_size，非期权contract_size=1).减券流水类型【transfer_biz_type in (19,49,57,86,433,434)】需要使用last_end_price_with_fee计算,
                2.其余非交易业务中(默认只有期权调整和公司行动，其余类型需新增),need_last=1且非零碎股的业务,均需获取上一次的旧成本基础数据/流水金额。其中换股特殊
                add:公司行动中的权益供股&红股from_source_type=55 and transfer_biz_type in (25,29),proceeds=流水数量*流水价格
                3.公司行动第三条零碎股,当前需求默认取值0
                以下非交易业务分两天执行情况暂不存在,不考虑：
                4.特例(不确定是否会出现):当公司行动中换股第二条数据在数据范围内排首位rn=1(根据from_source_type,from_source_id)，需获取换股业务第一步的成本基础
                5.期权调整(biz_type 104新股增持在前,103旧股清仓在后):如果104与103业务隔营业日进行,暂不考虑处理(理论需要重跑该两天，前一个营业日的104业务的成本等数值不对）
            */
            ,case 
                when tmp01.from_source_type=75 then -1*round((round(tmp01.add_share*tmp01.price*tmp01.contract_size,2)+tmp01.fee),2)
                when tmp01.from_source_type=65 then IF(tmp01.transfer_biz_type in (19,49,57,86,433,434),-1*(round(tmp01.add_share*coalesce(tmp01.last_end_price_with_fee,0)*tmp01.contract_size,2) + tmp01.fee),-1*(round(tmp01.add_share*tmp01.price*tmp01.contract_size,2) + tmp01.fee))
                when tmp01.from_source_type=55 and abs(tmp01.add_share)>0 and abs(tmp01.add_share)<1 and tmp01.rn=3 then 0
                when tmp01.from_source_type=55 and transfer_biz_type in (25,29) then round(tmp01.add_share*tmp01.price*tmp01.contract_size,2)
                when tmp01.from_source_type=55 and tmp01.need_last=1 then IF(tmp01.is_open=0,coalesce(lastb.current_cost,0),-coalesce(lastb.proceeds,0))
                when tmp01.from_source_type=45 and tmp01.need_last=1 and tmp01.transfer_biz_type=103 then coalesce(lastb.current_cost,0)
                else 0 end as proceeds
            -- 获取非交易业务第几条,考虑非交易业务隔天执行时，如为data范围首行无需考虑
            ,case
                when tmp01.from_source_type=55 then tmp01.rn
                when tmp01.from_source_type=45 then 
                    case when tmp01.transfer_biz_type=103 then 1 when tmp01.transfer_biz_type=104 then 2 else tmp01.rn end
                else 0 end as type_no
            ,case when tmp01.need_last=1 then coalesce(lastb.current_cost,0) end as last_cost   -- 整个数据每组首行的旧成本基础
        FROM dwd_sa_ast_holding_cost_log_di_tmp_01 tmp01 
        left join
        (-- 获取前一条成本价不应当包含from_source_type=55 and transfer_biz_type=0数据(该类当前不参与成本处理)
            select
                fund_account,stock_code,max(trade_time) as max_occur_time,max(ds) as max_ds
            from {dws}.{dws_sas_ast_trade_cost_detail_di}
            where ds<'{start_date}'
            and !(from_source_type=55 and transfer_biz_type=0)
            group by fund_account,stock_code
        ) htb
        on tmp01.need_last=1 and tmp01.fund_account=htb.fund_account  and tmp01.stock_code=htb.stock_code
        left join 
        (
            select
                fund_account
                ,stock_code
                ,trade_time
                ,from_source_id
                ,from_source_type
                ,from_source_sub_id
                ,current_cost
                ,proceeds
                ,ds
                ,ROW_NUMBER() OVER (PARTITION BY ds,fund_account,stock_code ORDER BY trade_time DESC,up_order_id DESC,is_first_open DESC) AS rn
            from {dws}.{dws_sas_ast_trade_cost_detail_di}
            where ds<'{start_date}'
        )  lastb
        on tmp01.fund_account=lastb.fund_account and tmp01.stock_code=lastb.stock_code 
        and htb.max_ds=lastb.ds and lastb.rn=1
    """
    # 流水金额处理
    dwd_sa_ast_holding_cost_log_di_02 = f"""
    with time_due_table as (
    SELECT   tt.ds
        ,tt.id
        ,tt.fund_account
        ,tt.exchange_type
        ,tt.from_source_id
        ,tt.from_source_id_new
        ,tt.from_source_sub_id
        ,tt.from_source_type
        ,tt.asset_account_id
        ,tt.stock_code
        ,tt.transfer_biz_type
        ,tt.operate_type
        ,tt.add_share01         as add_share02
        ,tt.price
        ,tt.entrust_fee
        ,tt.fee01               as fee02
        ,tt.bfo_current_share01   as bfo_current_share02
        ,tt.bfo_avg_cost_price
        ,tt.bfo_avg_cost_price_with_fee
        ,tt.end_current_share01 as end_current_share02
        ,tt.end_avg_cost_price
        ,tt.end_avg_cost_price_with_fee
        ,tt.last_end_price_with_fee
        ,tt.occur_time
        ,lead(coalesce(tt.occur_time,0),1,0) over(partition by tt.ds,tt.asset_account_id,tt.from_source_type, tt.from_source_id_new order by tt.from_source_sub_id asc) as next_occur_time
        ,lag(coalesce(tt.occur_time,0),1,0) over(partition by tt.ds,tt.asset_account_id,tt.from_source_type, tt.from_source_id_new order by tt.from_source_sub_id asc) as last_occur_time
        ,tt.up_order_id
        ,tt.status
        ,tt.features
        ,tt.create_time
        ,tt.update_time
        ,tt.create_by
        ,tt.update_by
        ,tt.contract_size
        ,tt.market
        ,tt.balance_log_date
        ,tt.trade_date
        ,tt.fix_amount
        ,tt.entrust_full_qty
        ,tt.last_send_time
        ,tt.load_time
        ,tt.source_sys_ident
        ,tt.source_inst
        ,tt.source_eng_tab_name
        ,tt.stock_cnt
        ,tt.is_wearing
        ,tt.is_first_open01     as is_first_open02
        ,tt.order_id
        ,tt.order_status
        ,tt.sequence_no
        ,tt.entrust_bs
        ,tt.entrust_type
        ,tt.entrust_way
        ,tt.assignment_type
        ,tt.flag_bit
        ,tt.need_last
        ,tt.group_id
        ,tt.is_open
        ,tt.group_rk
        ,tt.search_first_rn
        ,tt.rn
        ,tt.entrust_rn
        ,tt.amount
        ,tt.proceeds
        ,tt.type_no
        ,last_cost   -- 整个数据每组首行的旧成本基础
        -- 初步获取成本变动值，平仓方向只有data中每组首条才是正确的变动值,开仓方向的公司行动需要特殊处理获取前一条.公式求值后change交易取反
        ,case when tt.from_source_type=65 then (-1*tt.proceeds)
            when tt.from_source_type=1 then (tt.fix_amount)
            when tt.is_open=1 then -1*tt.proceeds 
            when tt.is_open=0 and tt.need_last=1 then (ROUND(tt.last_cost*tt.end_current_share01/tt.bfo_current_share01,2)-tt.last_cost)
            else 0 end as change
        ,case when tt.from_source_type=65 then 0
            when tt.from_source_type=1 then 0
            when tt.need_last=1 then 0
            when tt.is_open=1 then IF(tt.from_source_type in (45,55) and tt.transfer_biz_type not in (25,29),1,0)
            when tt.is_open=0  then 1
            else 1 end as change_again
        ,case 
            when tt.is_first_open01=1 then 
                case when tt.from_source_type=65 then (-1*tt.proceeds)
                    when tt.from_source_type=1 then (tt.fix_amount)
                    when tt.is_open=1 then -1*tt.proceeds
                    else 0 end
            when tt.need_last=1 and tt.is_first_open01=0 then 
                case when  tt.from_source_type=65 then -1*tt.proceeds +tt.last_cost
                when tt.from_source_type=1 then tt.fix_amount+tt.last_cost
                when tt.is_open=1 then -1*tt.proceeds+tt.last_cost
                when tt.is_open=0 and tt.need_last=1 then ROUND(tt.last_cost*tt.end_current_share01/tt.bfo_current_share01,2)
                else tt.last_cost end 
            end as current_cost
    FROM dwd_sa_ast_holding_cost_log_di_01 tt
    )
    SELECT 
         ds
        ,id
        ,fund_account
        ,exchange_type
        ,from_source_id
        ,from_source_id_new
        ,from_source_sub_id
        ,from_source_type
        ,asset_account_id
        ,stock_code
        ,transfer_biz_type
        ,operate_type
        ,add_share02
        ,price
        ,entrust_fee
        ,fee02
        ,bfo_current_share02
        ,bfo_avg_cost_price
        ,bfo_avg_cost_price_with_fee
        ,end_current_share02
        ,end_avg_cost_price
        ,end_avg_cost_price_with_fee
        ,last_end_price_with_fee
        ,occur_time
        ,case when from_source_type=45 and transfer_biz_type=103 then 
                    case when occur_time<coalesce(next_occur_time,last_occur_time,occur_time)
                        then occur_time else  coalesce(next_occur_time,last_occur_time,occur_time) end
            when from_source_type=45 and transfer_biz_type=104 then
                    case when occur_time>coalesce(last_occur_time,next_occur_time,occur_time)
                        then occur_time else  coalesce(last_occur_time,next_occur_time,occur_time) end
                when from_source_type=55 and type_no=1 then IF(occur_time>next_occur_time,next_occur_time,occur_time)
                when from_source_type=55 and type_no=2 then IF(occur_time<last_occur_time,last_occur_time,occur_time)
                else occur_time end as occur_time_new
        ,up_order_id
        ,status
        ,features
        ,create_time
        ,update_time
        ,create_by
        ,update_by
        ,contract_size
        ,market
        ,balance_log_date
        ,trade_date
        ,fix_amount
        ,entrust_full_qty
        ,last_send_time
        ,load_time
        ,source_sys_ident
        ,source_inst
        ,source_eng_tab_name
        ,stock_cnt
        ,is_wearing
        ,is_first_open02
        ,order_id
        ,order_status
        ,sequence_no
        ,entrust_bs
        ,entrust_type
        ,entrust_way
        ,assignment_type
        ,flag_bit
        ,need_last
        ,group_id
        ,is_open
        ,group_rk
        ,search_first_rn
        ,rn
        ,entrust_rn
        ,amount
        ,proceeds
        ,type_no
        ,last_cost   -- 整个数据每组首行的旧成本基础
        ,change
        ,change_again
        ,case when type_no in (1,2) then change else current_cost end as current_cost
    from time_due_table
    """
    # 成本变动值&成本基础处理:初步计算后的成本基础,换股业务获取同类型上一条的流水金额&成本基础,期权调整104获取下一条103的流水金额&成本基础,进行二次成本基础计算;
    # 成本变动值&成本基础处理step1
    cost_sql01 = """
    select 
        ct.asset_account_id
        ,concat(ct.id,'-',ct.is_first_open02)  as id
        ,ct.stock_code
        ,ct.from_source_type
        ,ct.type_no
        ,ct.change_again
        ,ct.is_first_open02 as is_first_open
        ,ct.is_open
        ,ct.bfo_current_share02 as bfo_current_share
        ,ct.end_current_share02 as end_current_share
        ,concat(ct.stock_code,'',ct.group_id)       as group_id
        ,ct.group_rk            as group_rk_new
        ,ct.proceeds
        ,ct.change
        ,ct.current_cost 
    from dwd_sa_ast_holding_cost_log_di_02 ct
    """
    # 包含换股和期权调整业务的处理
    cost_sql02 = f"""
    SELECT 
            t.asset_account_id
            ,concat(t.id,'-',t.is_first_open02)                                 as id
            ,coalesce(concat("new_",t1.id),concat(t.stock_code,'-',t.group_id)) as stock_code
            ,t.from_source_type
            ,t.type_no
            ,t.change_again
            ,IF(t.from_source_type not in (65,75),0,t.is_first_open02)        as is_first_open
            ,t.is_open
            ,t.bfo_current_share02    as bfo_current_share
            ,t.end_current_share02    as end_current_share
            ,coalesce(concat("new_",t1.id),concat(t.stock_code,'-',t.group_id)) as group_id
            ,row_number() over(PARTITION BY t.asset_account_id,coalesce(concat("new_",t1.id),concat(t.stock_code,'-',t.group_id)) ORDER BY t.occur_time_new,t.up_order_id,t.is_first_open02 ASC)               as group_rk_new
            ,t.proceeds
            ,t.change
            ,t.current_cost
    from dwd_sa_ast_holding_cost_log_di_02 t 
    left join (select row_number() over(order by group_set) as id,group_set from related_group_table) t1
    on array_contains(t1.group_set,concat(t.asset_account_id,'-',t.stock_code,'-',t.group_id))
    """

    insert_sql = f"""
        insert overwrite table {dws}.{dws_sas_ast_trade_cost_detail_di} partition(ds)
        SELECT   it.ds                          as init_date
                ,it.id
                ,tm.account_owner_id
                ,substr(tm.account_owner_id,2) as client_id
                ,puid.member_id
                ,puid.hs_no
                ,it.asset_account_id
                ,it.fund_account
                ,it.exchange_type
                ,case when it.exchange_type='P' then 'USD' when it.exchange_type='SA' then 'SAR' when it.exchange_type='K' then 'HKD' else null end as money_type
                ,it.order_id
                ,it.order_status
                ,it.from_source_id 
                ,it.from_source_sub_id
                ,it.sequence_no
                ,it.entrust_bs
                ,it.entrust_type
                ,it.entrust_way
                ,it.from_source_type
                ,case when it.from_source_type=75 then 1 else 2 end as data_type
                ,it.assignment_type as assignment_type
                ,it.flag_bit        as flag_bit
                ,it.transfer_biz_type
                ,it.balance_log_date
                ,it.trade_date
                ,it.trade_time
                ,it.stock_code
                ,it.is_first_open
                ,it.is_wearing
                ,it.operate_type
                ,it.add_share 
                ,it.price
                ,it.bfo_current_share 
                ,it.bfo_avg_cost_price
                ,it.bfo_avg_cost_price_with_fee
                ,it.end_current_share  
                ,it.end_avg_cost_price
                ,it.end_avg_cost_price_with_fee
                ,it.last_end_price_with_fee
                ,it.entrust_fee
                ,it.fee
                ,it.amount
                ,coalesce(csat.proceeds,it.proceeds) as proceeds
                ,coalesce(csat.change,it.change) as cost_change
                ,coalesce(csat.current_cost,it.current_cost) as current_cost
                ,coalesce(csat.proceeds,it.proceeds)+coalesce(csat.change,it.change)  as realized_pnl
                ,it.up_order_id
                ,it.status
                ,it.features
                ,it.contract_size
                ,it.fix_amount
                ,it.entrust_full_qty
                ,it.last_send_time
                ,now() as created_time
                ,now() as updated_time
                ,it.ds  as ds
            from
            (
                SELECT   ds
                        ,id
                        ,asset_account_id
                        ,fund_account
                        ,exchange_type
                        ,order_id
                        ,order_status
                        ,from_source_id 
                        ,from_source_sub_id
                        ,sequence_no
                        ,entrust_bs
                        ,entrust_type
                        ,entrust_way
                        ,from_source_type
                        ,assignment_type
                        ,flag_bit
                        ,transfer_biz_type
                        ,balance_log_date
                        ,trade_date
                        ,occur_time              as trade_time
                        ,stock_code
                        ,is_first_open02         as is_first_open
                        ,is_wearing
                        ,operate_type
                        ,add_share02             as add_share
                        ,price
                        ,bfo_current_share02     as bfo_current_share
                        ,bfo_avg_cost_price
                        ,bfo_avg_cost_price_with_fee
                        ,end_current_share02     as end_current_share
                        ,end_avg_cost_price
                        ,end_avg_cost_price_with_fee
                        ,last_end_price_with_fee
                        ,entrust_fee
                        ,fee02                   as fee
                        ,amount
                        ,proceeds
                        ,change
                        ,current_cost
                        ,up_order_id
                        ,status
                        ,features
                        ,contract_size
                        ,fix_amount
                        ,entrust_full_qty
                        ,last_send_time
                FROM dwd_sa_ast_holding_cost_log_di_02
                UNION ALL
                SELECT   ds
                        ,id
                        ,asset_account_id
                        ,fund_account
                        ,exchange_type
                        ,null                   as order_id
                        ,null                   as order_status
                        ,from_source_id 
                        ,from_source_sub_id
                        ,null                   as sequence_no
                        ,null                   as entrust_bs
                        ,null                   as entrust_type
                        ,null                   as entrust_way
                        ,from_source_type
                        ,0                       as assignment_type
                        ,0                       as flag_bit
                        ,transfer_biz_type
                        ,balance_log_date
                        ,trade_date
                        ,occur_time              as trade_time
                        ,stock_code
                        ,case when bfo_current_share = 0 and from_source_type<>1 then 1 else 0 end  as is_first_open
                        ,0                       as is_wearing
                        ,operate_type
                        ,add_share
                        ,price
                        ,bfo_current_share
                        ,bfo_avg_cost_price
                        ,bfo_avg_cost_price_with_fee
                        ,end_current_share
                        ,end_avg_cost_price
                        ,end_avg_cost_price_with_fee
                        ,last_end_price_with_fee
                        ,fee                     as entrust_fee
                        ,fee
                        ,add_share*price*contract_size as amount
                        ,0 as proceeds
                        ,0 as change
                        ,0 as current_cost
                        ,up_order_id
                        ,status
                        ,features
                        ,contract_size
                        ,fix_amount
                        ,entrust_full_qty
                        ,last_send_time
                FROM dwd_sa_ast_holding_cost_log_di_price
                where from_source_type=55 and transfer_biz_type=0
            ) it
            left join cost_table csat 
            on concat(it.id,'-',it.is_first_open)=csat.id
            left join 
            (
            SELECT distinct account_owner_id,id as fund_account from {dwd}.{dwd_sas_acc_base_money_account_di} where ds='{end_date}'
            ) tm 
            on  it.fund_account=tm.fund_account
            left join
            (
                SELECT distinct bss_id,member_id,hs_no  from {dws_sas_pty_user_info_df}
            ) puid
            on tm.account_owner_id=puid.bss_id
        """

    ####=========================================================================Code======================================================================================================####

    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    # Create temporary view
    spark.sql(dwd_sa_ast_holding_cost_log_di_price).createOrReplaceTempView("dwd_sa_ast_holding_cost_log_di_price")
    spark.sql(dwd_sa_ast_holding_cost_log_di_00).createOrReplaceTempView("dwd_sa_ast_holding_cost_log_di_00")
    spark.sql(dwd_sa_ast_holding_cost_log_di_01).createOrReplaceTempView("dwd_sa_ast_holding_cost_log_di_01")

    spark.sql(dwd_sa_ast_holding_cost_log_di_02).cache().createOrReplaceTempView(
        "dwd_sa_ast_holding_cost_log_di_02")

    # 获取具有换股业务的数据
    change_df = spark.sql("""
    select collect_set(concat(asset_account_id,'-',stock_code,'-',group_id)) as group_set
    from dwd_sa_ast_holding_cost_log_di_02
    where stock_cnt=2
    group by ds,asset_account_id,from_source_type,from_source_id_new
    """
                          )
    # 计算换股&期权调整业务数据的成本基础
    cost_sql = ''
    if change_df.count() == 0:
        print("无特殊业务")
        cost_sql = cost_sql01
    else:
        print("有换股期权调整等股票持仓变更特殊业务")
        cost_sql = cost_sql02
        merged_map(spark, change_df).createOrReplaceTempView("related_group_table")
    df = spark.sql(cost_sql)
    print("计算前数据准备")
    df.show(n=10, truncate=False)
    calculate_cost(spark, df).cache().createOrReplaceTempView("cost_table")
    print("计算后数据开始写入")

    spark.sql(insert_sql)


main()