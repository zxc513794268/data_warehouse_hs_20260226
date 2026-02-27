#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : ads_sa_crm_suspicious_transactions_data_di
# 程序版本 : Tickrs V1.00
# 功能描述 : ads层开发脚本
# @Author : Kaden Yang
# @Time   : 2023-06-12
# 执行命令 :
# 参数描述 :
#***************************************************************************************************

from pyspark.sql import SparkSession
import datetime
import sys



def getParameters(spark,execution_date):
    parameters={}
    t_date = 'sahm_dim.dim_sa_pub_trade_date_df'
    parameters['execution_date']= execution_date

    parameters['sa_trade_date'] = spark.read.table(t_date) \
        .filter(f"trade_date <= '{execution_date}' and sa_trade_status <> 0 ") \
        .select("trade_date").rdd.max()[0]
    parameters['us_trade_date'] = spark.read.table(t_date) \
        .filter(f"trade_date < '{execution_date}' and us_trade_status <> 0 ") \
        .select("trade_date").rdd.max()[0]
    parameters['last_sa_trade_date'] = spark.read.table(t_date) \
        .filter(f"trade_date < '{execution_date}' and sa_trade_status <> 0 ") \
        .select("trade_date").rdd.max()[0]
    parameters['trade_date'] = spark.read.table(t_date) \
        .filter(f"trade_date <= '{execution_date}' and sa_trade_status <> 0 ") \
        .select("trade_date").rdd.max()[0]


    return  parameters

def main():
    # 获取spark执行环境
    spark = SparkSession.builder.appName("ads_sa_crm_suspicious_transactions_data_di").enableHiveSupport().getOrCreate()

    ##  获取自定义参数
    execution_date = str(sys.argv[1])

    target_table   ='sahm_ads.ads_sa_crm_suspicious_transactions_data_di'

    source_table01 ='sahm_dwd.dwd_sas_trd_stock_trade_entrust_di'
    source_table02 ='sahm_dws.dws_sas_var_stock_price_inf_di'
    # todo 修改为dim_sa_pub_stock_basic_inf_df
    source_table03 ='sahm_dim.dim_sa_pub_stock_basic_inf_df'

    #入金
    source_table04 ='sahm_dws.dws_sas_trd_client_asset_jour_inf_di'
    source_table05 ='sahm_dwd.dwd_sas_trd_us_trade_entrust_di'
    source_table06 ='sahm_dws.dws_sas_var_stock_price_inf_di'

    #判断用户关系
    source_table07 ='sahm_dwd.dwd_sas_acc_account_owner_relate_df'
    source_table08 ='sahm_dws.dws_sas_pty_account_base_info_di'

    #用户基础信息表：地址/渠道/姓名
    t_address_channel = 'sahm_dws.dws_sas_pty_user_info_df'

    #股票交易订单明细
    source_table09 ='sahm_dwd.dwd_sas_trd_stock_trade_order_df'

    #用户总资产
    t_asset ='sahm_dws.dws_sas_ast_client_asset_inf_di'

    #沙股15:40现价获取
    t_minute ='sahm_dwd.dwd_sas_var_hq_minutes_data_di'

    #个人股票总成交量
    t_personVolume ='sahm_dws.dws_sas_trd_client_trade_success_detail_di'

    #用户权限表
    t_biz_access_control = 'sahm_dwd.dwd_sas_agt_biz_access_control_df'

    #股票信息表：股票总市值获取
    # todo 改为dim_sa_pub_stock_basic_inf_df
    t_stock ='sahm_dim.dim_sa_pub_stock_basic_inf_df'

    result = getParameters(spark,execution_date)
    sa_trade_date = result['sa_trade_date']
    last_sa_trade_date = result['last_sa_trade_date']
    us_trade_date = result['us_trade_date']
    trade_date= result['trade_date']

    #获取汇率
    hk_rate = spark.sql(f"""select rate from sahm_dim.dim_sa_pub_settle_exchange_rate_df where balance_log_date <= '{execution_date}' and exchange_rate_type = 3 and origin_money_type = 2 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1""").collect()[0].rate

    us_rate = spark.sql(f"""select rate from sahm_dim.dim_sa_pub_settle_exchange_rate_df where balance_log_date <= '{execution_date}' and exchange_rate_type = 3 and origin_money_type = 4 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1""").collect()[0].rate

    # 沙特可疑交易
    # Author: kaden
    # Date: 2023/06/12
    sql01 =f'''
        with tp as( -- tp作为E类临时表
            /*可疑交易E类:
            于09:30-16:00期间,股票的成交量占当天股票的总成交量超过20%（单个客户）
            */
            SELECT
                tmp.curr_date as curr_date
                ,tmp.curr_time as curr_time
                ,tmp.entrust_no as entrust_no
                ,tmp.client_id as client_id
                ,tmp.entrust_bs as entrust_bs
                ,tmp.exchange_type as exchange_type
                ,tmp.stock_code as stock_code
                ,tmp.entrust_price as entrust_price
                ,tmp.entrust_amount as entrust_amount
                ,tmp.business_amount as business_amount
                ,NULL as gear_cnt
                ,NULL as client_id_2
                ,NULL as entrust_price_2
                ,'E' as exception_type
                ,NULL as features
            FROM (
                SELECT
                    date_format(tmp_a.entrust_time,'yyyy-MM-dd') as curr_date
                    ,date_format(tmp_a.entrust_time,'HH:mm:ss')as curr_time
                    ,tmp_a.order_id as entrust_no
                    ,tmp_a.account_owner_id as client_id
                    ,tmp_a.buy_or_sell as entrust_bs
                    ,tmp_a.exchange_type as exchange_type
                    ,tmp_a.stock_code as stock_code
                    ,tmp_a.entrust_price as entrust_price
                    ,tmp_a.quantity_share as entrust_amount
                    ,tmp_a.success_quantity_share as business_amount
                    ,tmp_b.account_owner_id as client_id_b
                    ,tmp_b.exchange_type as exchange_type_b
                    ,tmp_b.stock_code as stock_code_b
                from {source_table01} tmp_a
                left join(
                    SELECT
                        oa.account_owner_id
                        ,oa.exchange_type as exchange_type
                        ,oa.stock_code as stock_code
                    FROM(
                        SELECT
                        t1.curr_date
                        ,t1.account_owner_id
                        ,t1.exchange_type
                        ,max(t1.curr_time) as curr_time
                        ,max(t1.entrust_no) as entrust_no
                        ,t1.stock_code
                        ,max(t1.entrust_price) as entrust_price
                        ,sum(t1.entrust_amount) as entrust_amount
                        ,sum(t1.business_amount) as business_amount
                        FROM(
                            SELECT
                            date_format(entrust_time,'yyyy-MM-dd') as curr_date
                            ,date_format(entrust_time,'HH:mm:ss')as curr_time
                            ,order_id as entrust_no
                            ,account_owner_id
                            ,buy_or_sell as entrust_bs
                            ,exchange_type
                            ,stock_code
                            ,entrust_price
                            ,quantity_share as entrust_amount
                            ,success_quantity_share as business_amount
                            FROM {source_table01}
                            where  entrust_type = 1
                            and market = 8
                            and abs(success_quantity_share) >0
                            and date_format(entrust_time,'HH:mm:ss') >= '09:30:00'
                            and date_format(entrust_time,'HH:mm:ss') <= '16:10:00'
                            and ds = '{sa_trade_date}'
                            and trade_date ='{sa_trade_date}') t1
                        GROUP BY t1.curr_date,t1.account_owner_id,t1.exchange_type,t1.stock_code )oa
                    LEFT JOIN(
                        SELECT
                        distinct stock_code
                        ,trade_date as kline_date
                        ,turnover as turnover
                        ,volume
                        FROM {source_table02}
                        WHERE ds = '{sa_trade_date}' )ob ON oa.stock_code = ob.stock_code
                    WHERE oa.business_amount >= ob.volume * 0.2
                )tmp_b on tmp_a.account_owner_id = tmp_b.account_owner_id and tmp_a.exchange_type = tmp_b.exchange_type and tmp_a.stock_code = tmp_b.stock_code
            )tmp where tmp.client_id_b is not null and tmp.exchange_type_b is not null and tmp.stock_code_b is not null
        )
        /*可疑交易A类:
        当日相同股票取消下单次数超过20次(同一客戶, 同一股票, 同一日期)
        */
        (SELECT
             date_format(a.entrust_time,'yyyy-MM-dd') as curr_date
            ,date_format(a.entrust_time,'HH:mm:ss') as curr_time
            ,a.entrust_no as entrust_no
            ,a.account_owner_id as client_id
            ,a.entrust_bs as entrust_bs
            ,a.exchange_type as exchange_type
            ,a.stock_code as stock_code
            ,a.entrust_price as entrust_price
            ,a.entrust_amount as entrust_amount
            ,0 as business_amount
            ,gear_cnt
            ,NULL as client_id_2
            ,NULL as entrust_price_2
            ,'A' as exception_type
            ,NULL as features
        FROM(SELECT
                account_owner_id
                ,buy_or_sell as entrust_bs
                ,stock_code
                ,entrust_time
                ,exchange_type
                ,entrust_id_in_market as entrust_no
                ,count(entrust_id_in_market) over(partition by account_owner_id,stock_code,trade_date) as gear_cnt
                ,entrust_price
                ,quantity_share as entrust_amount
                ,row_number() over(partition by account_owner_id,stock_code,trade_date order by entrust_time desc) as rk
             FROM {source_table09}
             where trade_date = '{sa_trade_date}'
             and market = 8
             and trade_status = 26                    -- 26表示订单已撤
        ) a
        where gear_cnt > 20 and rk = 1
        )
        UNION ALL
        /*可疑交易B类:
        于14:45-15:00期间,客戶下单的委托价高于或低于14:40時的现价10%
        */
        (SELECT
            distinct a.curr_date as curr_date
            ,a.curr_time as curr_time
            ,a.entrust_no as entrust_no
            ,a.account_owner_id as client_id
            ,a.entrust_bs as entrust_bs
            ,a.exchange_type as exchange_type
            ,a.stock_code as stock_code
            ,a.entrust_price as entrust_price
            ,a.entrust_amount as entrust_amount
            ,a.business_amount as business_amount
            ,NULL as gear_cnt
            ,NULL as client_id_2
            ,NULL as entrust_price_2
            ,'B' as exception_type
            ,NULL as features
        FROM(
            SELECT
                order_id as entrust_no
                ,account_owner_id
                ,date_format(entrust_time,'yyyy-MM-dd') as curr_date
                ,date_format(entrust_time,'HH:mm:ss') as curr_time
                ,exchange_type
                ,stock_code
                ,buy_or_sell as entrust_bs
                ,quantity_share as entrust_amount
                ,entrust_price
                ,success_quantity_share as business_amount
                ,success_price
                FROM {source_table01}
                WHERE ds='{sa_trade_date}'
                and market = 8
                and entrust_type =1
                and trade_date ='{sa_trade_date}'
                and abs(success_quantity_share) >0
                and date_format(entrust_time,'HH:mm:ss') >= '14:45:00'
                and date_format(entrust_time,'HH:mm:ss') <= '15:00:00'
            ) a
            INNER JOIN
            (
                    SELECT
                        stock_code
                        ,close
                       FROM  {t_minute}
                       where ds = '{sa_trade_date}' and date_format(kline_datetime,'HH:mm:ss')='14:40:00'       -- 每一只股票在14:40的现价
            ) c ON a.stock_code = c.stock_code
            WHERE a.entrust_price > (nvl(c.close,0.00)*1.1) or a.entrust_price < (nvl(c.close,0.00)*0.9)
        )
        UNION ALL
        /*可疑交易C类:
        当天客户的单笔交易成交金额大于500万沙特里亚尔
        */
        (SELECT
            distinct date_format(entrust_time,'yyyy-MM-dd') as curr_date
            ,date_format(entrust_time,'HH:mm:ss') as curr_time
            ,order_id as entrust_no
            ,account_owner_id as client_id
            ,buy_or_sell as entrust_bs
            ,'SA' as exchange_type
            ,stock_code
            ,entrust_price
            ,quantity_share as entrust_amount
            ,success_quantity_share as business_amount
            ,NULL as gear_cnt
            ,NULL as client_id_2
            ,NULL as entrust_price_2
            ,'C' as exception_type
            ,NULL as features
        FROM (
            SELECT
                entrust_time
                ,order_id
                ,account_owner_id
                ,buy_or_sell
                ,trade_platform
                ,stock_code
                ,entrust_price
                ,success_price
                ,money_type
                ,case
                    when money_type = 2 then success_amount * {hk_rate} --港币
                    when money_type = 4 then success_amount * {us_rate} --美元
                    else success_amount
                end as success_amount                      -- 统一换算为沙币
                ,quantity_share
                ,success_quantity_share
                FROM {source_table01}
            WHERE ds = '{sa_trade_date}'
            and market = 8
            and entrust_type = 1
            and trade_date ='{sa_trade_date}'
        ) a
        where a.success_amount > 5000000 -- 单笔交易成交金额大于500万沙特币
        )
        UNION ALL
        /* 可疑交易D类
        於09:30-10:00或15:00-15:20期间,客戶出現不寻常的委托:
        仅以最低股下单同一只股票,委托次数多於或等於10次(同一时间段出现十次及其以上)
        */
        (SELECT
            curr_date
            ,max(curr_time) as curr_time
            ,max(entrust_no) as entrust_no
            ,account_owner_id as client_id
            ,entrust_bs
            ,exchange_type
            ,t1.stock_code as stock_code
            ,max(entrust_price) as entrust_price
            ,sum(entrust_amount) as entrust_amount
            ,sum(business_amount) as business_amount
            ,count(distinct entrust_no) as gear_cnt
            ,NULL as client_id_2
            ,NULL as entrust_price_2
            ,'D' as exception_type
            ,NULL as features
        FROM(
            SELECT
            date_format(entrust_time,'yyyy-MM-dd') as curr_date
            ,date_format(entrust_time,'HH:mm:ss') as curr_time
            ,case
                when date_format(entrust_time,'HH:mm:ss') >= '09:30:00' and date_format(entrust_time,'HH:mm:ss') <= '10:00:00' then 1
                when date_format(entrust_time,'HH:mm:ss') >= '15:00:00' and date_format(entrust_time,'HH:mm:ss') <= '15:20:00' then 2
                end as time_type            -- 新增,区分时间段
            ,order_id as entrust_no
            ,account_owner_id
            ,buy_or_sell as entrust_bs
            ,exchange_type
            ,stock_code
            ,entrust_price
            ,quantity_share as entrust_amount
            ,success_quantity_share as business_amount
            FROM {source_table01}
            WHERE entrust_type = 1
            and market = 8
            and ((date_format(entrust_time,'HH:mm:ss') >= '09:30:00' and date_format(entrust_time,'HH:mm:ss') <= '10:00:00')
            or (date_format(entrust_time,'HH:mm:ss') >= '15:00:00' and date_format(entrust_time,'HH:mm:ss') <= '15:20:00'))
            and ds = '{sa_trade_date}'
            and trade_date ='{sa_trade_date}' )t1
        LEFT JOIN(
            SELECT
            stock_code
            ,lot_size
            FROM {source_table03}
            where exchange_type = 'SA' and ds = '{sa_trade_date}') t2 on t1.stock_code = t2.stock_code
        where t1.entrust_amount = t2.lot_size
        GROUP BY t1.curr_date,t1.account_owner_id,t1.entrust_bs,t1.exchange_type,t1.stock_code,t1.time_type
        HAVING COUNT(DISTINCT t1.entrust_no) >= 10
        )
        UNION ALL
        /*可疑交易E类:
            于09:30-16:00期间,股票的成交量占当天股票的总成交量超过20%（单个客户）
            */
        (SELECT
            curr_date
            ,curr_time
            ,entrust_no
            ,client_id
            ,entrust_bs
            ,exchange_type
            ,stock_code
            ,entrust_price
            ,entrust_amount
            ,business_amount
            ,gear_cnt
            ,client_id_2
            ,entrust_price_2
            ,exception_type
            ,features
        from tp    -- E类可疑交易临时表
        )
        UNION ALL
        /*可疑交易F类:
        半年內沒有任何交易,突然入金做大量交易,成交金額超過100万沙特里亚尔
        */
        (SELECT
           bb.curr_date as curr_date
          ,bb.CURR_TIME as curr_time
          ,bb.entrust_no as entrust_no
          ,aa.account_owner_id as client_id
          ,bb.entrust_bs as entrust_bs
          ,bb.exchange_type
          ,bb.stock_code
          ,bb.entrust_price as entrust_price
          ,bb.entrust_amount as entrust_amount
          ,bb.business_amount
          ,0 as gear_cnt
          ,NULL as client_id_2
          ,NULL as entrust_price_2
          ,'F' as exception_type
          ,NULL as features
        FROM(select
               oa.trade_date
              ,oa.member_id
              ,ob.bss_id as account_owner_id
             FROM(SELECT
                    trade_date
                    ,member_id
                  FROM {source_table04}
                  where trade_date = '{sa_trade_date}'
                  and business_type = 1)oa
            LEFT JOIN {t_address_channel} ob   on oa.member_id = ob.member_id
            LEFT JOIN(SELECT account_owner_id
                       FROM {source_table01}
                       WHERE entrust_type = 1
                       and market = 8
                       and abs(success_quantity_share) >0
                       and ds >= date_format(date_sub('{sa_trade_date}',180),'yyyy-MM-dd')
                       and ds < '{sa_trade_date}'
                       GROUP BY account_owner_id ) oc on ob.bss_id = oc.account_owner_id
            WHERE oa.member_id is not null and oc.account_owner_id is null )aa
        LEFT JOIN(SELECT
                    entrust_no
                    ,date_format(entrust_time,'yyyy-MM-dd') as curr_date
                    ,date_format(entrust_time,'HH:mm:ss') as curr_time
                    ,account_owner_id
                    ,'SA' as exchange_type
                    ,stock_code
                    ,entrust_bs
                    ,entrust_amount
                    ,entrust_price
                    ,business_amount
                    ,success_amount
                  FROM(SELECT
                         account_owner_id
                         ,buy_or_sell as entrust_bs
                         ,trade_platform
                         ,order_id as entrust_no
                         ,stock_code
                         ,max(entrust_time) as entrust_time
                         ,max(entrust_price) as entrust_price
                         ,sum(quantity_share) as entrust_amount
                         ,sum(success_quantity_share) as business_amount
                         ,sum(case
                                when currency = 'HKD' then success_amount * {hk_rate}
                                when currency = 'USD' then success_amount * {us_rate}
                                else success_amount end) as success_amount        -- 换算成沙特里亚尔
                      FROM {source_table01}
                      where entrust_type = 1
                      and market = 8
                      and abs(success_quantity_share) >0
                      and ds= '{sa_trade_date}'
                      and trade_date ='{sa_trade_date}'
                      GROUP BY account_owner_id,buy_or_sell,trade_platform,order_id,stock_code)a
            )bb ON aa.account_owner_id = bb.account_owner_id
        WHERE bb.account_owner_id is not null and bb.success_amount > 1000000
        )
        UNION ALL
        /*可疑交易G类:
        比较Total Net Worth与单笔交易金額,单笔交易金额超过Total Net Worth 10倍(可以与初期资产进行比较)
        */
        (SELECT
            distinct date_format(a.entrust_time,'yyyy-MM-dd') as curr_date
            ,date_format(a.entrust_time,'HH:mm:ss') as curr_time
            ,a.order_id as entrust_no
            ,a.account_owner_id as client_id
            ,a.buy_or_sell as entrust_bs
            ,exchange_type
            ,a.stock_code
            ,a.entrust_price
            ,a.quantity_share as entrust_amount
            ,a.success_quantity_share as business_amount
            ,NULL as gear_cnt
            ,NULL as client_id_2
            ,NULL as entrust_price_2
            ,'G' as exception_type
            ,NULL as features
            FROM {source_table01}  a
            LEFT JOIN
            (
                SELECT
                    client_id
                    ,bfo_net_balance -- 期初总净资产
                FROM {t_asset} where ds= '{sa_trade_date}'
            ) t
            on a.client_id = t.client_id
            WHERE a.ds = '{sa_trade_date}'
            and a.market = 8
            and a.entrust_type =1
            and a.trade_date ='{sa_trade_date}'
            and nvl(abs(t.bfo_net_balance),0)>0
            and (case 
                    when a.money_type = 2 then a.success_amount * {hk_rate}
                    when a.money_type = 4 then a.success_amount * {us_rate}
                    else a.success_amount end) > abs(t.bfo_net_balance) * 10
        )
        UNION ALL
        /*可疑交易I类:
        2個客戶於同一個IP上交易同一股票而且交易方向不同, 次數超過10次(1、尽量找出IP地址如果获取不到则无需处理 2、是指同一天交易,以下单为准,无需成交)
        两个客户为固定的a和b:
        当a买b卖和a卖b买,a和b可疑交易次数为2;达到10次即为可疑交易
        */
        (SELECT  date_format(t.entrust_time,'yyyy-MM-dd') AS curr_date
               ,date_format(t.entrust_time,'HH:mm:ss')   AS curr_time
               ,t.order_id                               AS entrust_no
               ,t.account_owner_id                       AS client_id
               ,t.buy_or_sell                            AS entrust_bs
               ,'SA'                                      AS exchange_type
               ,t.stock_code
               ,t.entrust_price
               ,t.quantity_share                         AS entrust_amount
               ,nvl(t.success_quantity_share,0)          AS business_amount
               ,NULL                                     AS gear_cnt
               ,t.user_ip1                               AS client_id_2 -- 记录
               ,NULL                                     AS entrust_price_2
               ,'I'                                      AS exception_type
               ,t.user_ip1                               AS features
        FROM
        (
            SELECT  account_owner_id
                   ,buy_or_sell
                   ,stock_code
                   ,entrust_time
                   ,order_id
                   ,entrust_price
                   ,quantity_share
                   ,success_quantity_share
                   ,nvl(user_ip1,user_ip2) as user_ip1
            FROM {source_table01}
            WHERE ds = '{sa_trade_date}'
            AND trade_date = '{sa_trade_date}'
            AND market = 8
        ) t
        INNER JOIN
        (
            SELECT  a.account_owner_id
                   ,'1'         AS buy
                   ,b.account_owner_id AS client_id2
                   ,'2'         AS sell
                   ,a.stock_code
                   ,a.user_ip1
            FROM
            (
                SELECT  account_owner_id
                       ,stock_code
                       ,nvl(user_ip1,user_ip2) as user_ip1
                FROM {source_table01}
                WHERE ds = '{sa_trade_date}'
                AND trade_date = '{sa_trade_date}'
                AND market = 8
                AND buy_or_sell = 1 -- 买
                AND nvl(user_ip1,user_ip2) is not null
                GROUP BY  account_owner_id
                         ,stock_code
                         ,nvl(user_ip1,user_ip2)
                HAVING COUNT(distinct order_id) > 10
            ) a
            INNER JOIN
            (
                SELECT  account_owner_id
                       ,stock_code
                       ,nvl(user_ip1,user_ip2) as user_ip1
                FROM {source_table01}
                WHERE ds = '{sa_trade_date}'
                AND trade_date = '{sa_trade_date}'
                AND market = 8
                AND buy_or_sell = 2 -- 卖
                AND nvl(user_ip1,user_ip2) is not null
                GROUP BY  account_owner_id
                         ,stock_code
                         ,nvl(user_ip1,user_ip2)
                HAVING COUNT(distinct order_id) > 10
            ) b
            ON a.stock_code = b.stock_code AND a.user_ip1 = b.user_ip1 AND a.account_owner_id <> b.account_owner_id -- 2個客戶於同一個IP上交易同一股票
            WHERE b.account_owner_id is not null
            GROUP BY  a.account_owner_id
                     ,b.account_owner_id
                     ,a.stock_code
                     ,a.user_ip1
        ) t1
        ON t.stock_code = t1. stock_code
        AND t.user_ip1 = t1.user_ip1
        AND ((t.account_owner_id = t1.account_owner_id AND t.buy_or_sell = t1.buy) or (t.account_owner_id = t1.account_owner_id AND t.buy_or_sell = t1.sell))
        GROUP BY  t.account_owner_id
                 ,t.buy_or_sell
                 ,t.stock_code
                 ,t.entrust_time
                 ,t.order_id
                 ,t.entrust_price
                 ,t.quantity_share
                 ,t.success_quantity_share
                 ,t.user_ip1
            )
    '''
    # 沙股可疑交易中排除以下特列情况后才定义为可疑交易
    sql_judge = f'''
        SELECT  /*+ COALESCE(2)  */
            a.curr_date
            ,a.curr_time
            ,a.entrust_no
            ,a.client_id
            ,a.entrust_bs
            ,a.exchange_type
            ,a.stock_code
            ,a.entrust_price
            ,a.entrust_amount
            ,a.business_amount
            ,a.gear_cnt
            ,a.client_id_2
            ,a.entrust_price_2
            ,NULL as features
            ,a.exception_type
            ,round(b.pre_close,3) as pre_close
            ,concat(round(a.entrust_price),':',round(b.pre_close,3)) as entrustVsPre
            ,cast(b.volume as decimal(20,2)) as volume
            ,concat(round(c.person_volume*100/b.volume,3),'%') as volume_ratio
            ,b.close
            ,round(b.turnover/b.volume,3) as ave_close
        FROM tmp_01 a
        left join
        (
            SELECT
                 stock_code
                ,max(last_price) as close
                ,max(pre_close)  as pre_close
                ,max(trade_date) as kline_date
                ,max(turnover)   as turnover
                ,max(volume)     as volume
                FROM {source_table02}
                WHERE ds = '{sa_trade_date}'
                group by stock_code
        ) b
        on a.stock_code = b.stock_code
        left join
        (
            select
                account_owner_id
                ,stock_code
                ,sum(total_quantity) as person_volume
            FROM {t_personVolume}
            WHERE ds = '{sa_trade_date}'
            and exchange_type='SA'
            group by account_owner_id,stock_code
        ) c
        on a.client_id = c.account_owner_id  and a.stock_code = c.stock_code
        left join
        (
            SELECT
                stock_code
                ,max(total_market_value) as total_market_value -- 股票总市值
            FROM {t_stock}
            where exchange_type = 'SA'
            and ds = '{sa_trade_date}'
            group by stock_code
        ) d
        on a.stock_code = d.stock_code
        where c.person_volume >= b.volume*0.1                -- 排除条件1:客戶当日的股票成交量佔該股票的總成交量不足10%
        and nvl(d.total_market_value,0) <= 50000000000    -- 排除股票总市值超過500億的交易
    '''
    #美股可疑交易
    sql03=f'''
        /*
        A. 當天客戶的單筆交易成交金額大於 100 萬美元
        */
        SELECT
            distinct date_format(entrust_time,'yyyy-MM-dd') as curr_date
            ,date_format(entrust_time,'HH:mm:ss') as curr_time
            ,order_id as entrust_no
            ,account_owner_id as client_id
            ,side as entrust_bs
            ,'P' as exchange_type
            ,stock_code
            ,price as entrust_price
            ,quantity as entrust_amount
            ,cumulative_quantity as business_amount
            ,0 as gear_cnt
            ,'' as client_id_2
            ,cast(0.00 as decimal) as entrust_price_2
            ,'' as features
            ,'A' as exception_type
        FROM {source_table05}
        WHERE (case 
                   when currency = 2 then cumulative_amount * {hk_rate}
                   when currency = 4 then cumulative_amount * {us_rate}
                   else cumulative_amount end) >= 1000000 * {us_rate}
        AND ds >= '{us_trade_date}'
        and entrust_type = 1  -- 1为交易,2撤单,3改单
        and trade_date = '{us_trade_date}'
        UNION ALL
        /*
        B. 當日交易的Y盤 (買賣雙方都是華盛客戶)
        */
        SELECT
            a.curr_date
            ,a.curr_time
            ,greatest(a.entrust_no,b.entrust_no) as entrust_no
            ,a.account_owner_id as client_id
            ,'3' as entrust_bs
            ,'P' as exchange_type
            ,a.stock_code
            ,a.entrust_price
            ,a.entrust_amount
            ,a.business_amount
            ,0 as gear_cnt
            ,b.account_owner_id as client_id_2
            ,b.entrust_price as entrust_price_2
            ,'' as features
            ,'B' as exception_typ
        FROM(SELECT
                date_format(entrust_time,'yyyy-MM-dd') as curr_date
                ,date_format(entrust_time,'HH:mm:ss') as curr_time
                ,order_id as entrust_no
                ,account_owner_id
                ,side as entrust_bs
                ,stock_code
                ,price as entrust_price
                ,quantity as entrust_amount
                ,cumulative_quantity as business_amount
            FROM {source_table05}
            where entrust_type = 1  -- 1为交易
            and  abs(cumulative_quantity) > 0
            and side = 1 -- 1 买入,2卖出,3同时买入和卖出,5卖空
            and ds >= '{us_trade_date}'
            and trade_date = '{us_trade_date}')a
        INNER JOIN (
            SELECT
                date_format(entrust_time,'yyyy-MM-dd') as curr_date
                ,date_format(entrust_time,'HH:mm:ss') as curr_time
                ,order_id as entrust_no
                ,account_owner_id
                ,side as entrust_bs
                ,stock_code
                ,price as entrust_price
                ,quantity as entrust_amount
                ,cumulative_quantity as business_amount
            FROM {source_table05}
            where entrust_type = 1
            and  abs(cumulative_quantity) > 0
            and side = 2    -- 1 买入,2卖出,3同时买入和卖出,5卖空
            and ds >= '{us_trade_date}'
            and trade_date = '{us_trade_date}') b on a.curr_date= b.curr_date and a.curr_time= b.curr_time  and a.stock_code= b.stock_code and a.business_amount = b.business_amount
        WHERE a.account_owner_id <> b.account_owner_id
        UNION ALL
        /*
        C. 客戶取消訂單多於 20 次 (同一隻股票/股票期權)
        */
        SELECT
            date_format(a.entrust_time,'yyyy-MM-dd') as curr_date
            ,date_format(a.entrust_time,'HH:mm:ss') as curr_time
            ,a.entrust_no
            ,a.account_owner_id as client_id
            ,'3' as entrust_bs
            ,'P' as exchange_type
            ,a.stock_code
            ,a.entrust_price
            ,a.entrust_amount
            ,a.business_amount
            ,b.gear_cnt
            ,'' as client_id_2
            ,cast(0.00 as decimal)  as entrust_price_2
            ,'' as features
            ,'C' as exception_typ
        FROM(SELECT
                account_owner_id
                ,stock_code
                ,entrust_time
                ,trade_date
                ,order_id as entrust_no
                ,price as entrust_price
                ,quantity as entrust_amount
                ,cumulative_quantity as business_amount
                ,row_number() over(partition by account_owner_id,stock_code,trade_date order by entrust_time desc) as rk
            FROM {source_table05}
            WHERE entrust_type =2   -- 1为交易,2撤单,3改单
            and ds >= '{us_trade_date}'
            and stock_type in (32,8192) -- 32/8192分别为为美股股票/美股期权
            and trade_date = '{us_trade_date}'
        ) a
        inner join
        (   SELECT
                account_owner_id
                ,stock_code
                ,trade_date
                ,count(distinct order_id) as gear_cnt
            FROM {source_table05}
            WHERE entrust_type =2   -- 1为交易,2撤单,3改单
            and ds >= '{us_trade_date}'
            and stock_type in (32,8192) -- 32/8192分别为为美股股票/美股期权
            and trade_date = '{us_trade_date}'
            group by account_owner_id, stock_code, trade_date
            having count(distinct order_id)>20  -- 取消訂單多於 20 次
        ) b
        on a.account_owner_id = b.account_owner_id and a.stock_code = b.stock_code and a.trade_date = b.trade_date
        where rk=1   -- 可疑交易展示取最后一笔交易
        UNION ALL
        /*
        D. 客戶交易单支股票的成交量佔當天该股票的總成交量超過30%
        */
        SELECT
             oa.curr_date
            ,oa.curr_time
            ,oa.entrust_no
            ,oa.account_owner_id as client_id
            ,'3' as entrust_bs
            ,oa.exchange_type
            ,oa.stock_code
            ,oa.entrust_price
            ,oa.entrust_amount
            ,oa.business_amount
            ,0 as gear_cnt
            ,'' as client_id_2
            ,cast(0.00 as decimal)  as entrust_price_2
            ,'' as features
            ,'D' as exception_type
        FROM(SELECT
               t1.curr_date
               ,t1.account_owner_id
               ,t1.exchange_type
               ,max(t1.curr_time) as curr_time
               ,max(t1.entrust_no) as entrust_no
               ,t1.stock_code
               ,max(t1.entrust_price) as entrust_price
               ,sum(t1.entrust_amount) as entrust_amount
               ,sum(t1.business_amount) as business_amount
            FROM(SELECT
                   date_format(entrust_time,'yyyy-MM-dd') as curr_date
                   ,date_format(entrust_time,'HH:mm:ss') as curr_time
                   ,order_id as entrust_no
                   ,account_owner_id
                   ,side as entrust_bs
                   ,'P' as exchange_type
                   ,stock_code
                   ,price as entrust_price
                   ,quantity as entrust_amount
                   ,cumulative_quantity as business_amount
                FROM {source_table05}
                where abs(cumulative_quantity) > 0
                and ds >= '{us_trade_date}'
            and trade_date = '{us_trade_date}')t1
            GROUP BY t1.curr_date,t1.account_owner_id,t1.exchange_type,t1.stock_code) oa
        LEFT JOIN(SELECT
                    trade_date
                    ,stock_code as security_code
                    ,volume
                    ,turnover
                FROM {source_table06}
                where ds >= '{us_trade_date}'
                and trade_date = '{us_trade_date}' ) ob ON oa.stock_code = ob.security_code
        WHERE oa.business_amount >= ob.volume*0.3
        UNION ALL
        /*
        E. 半年内沒有任何交易,突然入金做大量交易,成交金額超過100萬美元
        */
        SELECT
             bb.curr_date as curr_date
            ,bb.CURR_TIME as curr_time
            ,bb.entrust_no as entrust_no
            ,aa.account_owner_id as client_id
            ,bb.entrust_bs as entrust_bs
            ,bb.exchange_type
            ,bb.stock_code
            ,bb.entrust_price as entrust_price
            ,bb.entrust_amount as entrust_amount
            ,bb.business_amount as business_amount
            ,0 as gear_cnt
            ,'' as client_id_2
            ,cast(0.00 as decimal)  as entrust_price_2
            ,'' as features
            ,'E' as exception_type
        FROM(select
                 oa.trade_date
                ,oa.member_id
                ,ob.bss_id as account_owner_id
             FROM(SELECT
                    trade_date
                    ,member_id
                 FROM {source_table04}
                 where trade_date = '{us_trade_date}' 
                 AND business_type = 1 ) oa
            LEFT JOIN {t_address_channel} ob  on oa.member_id=ob.member_id
            LEFT JOIN(SELECT account_owner_id
                       FROM {source_table05}
                       WHERE entrust_type <> 3
                       and abs(cumulative_quantity) > 0
                       and ds >= date_format(date_sub('{us_trade_date}',181),'yyyy-MM-dd')
                       and ds < '{us_trade_date}'
                       GROUP BY account_owner_id )oc ON ob.bss_id = oc.account_owner_id
                     WHERE oa.member_id is not null
                     AND oc.account_owner_id is null
            )aa
        LEFT JOIN(SELECT
                    entrust_no
                    ,date_format(entrust_time,'yyyy-MM-dd') as curr_date
                    ,date_format(entrust_time,'HH:mm:ss') as curr_time
                    ,account_owner_id
                    ,'P' as exchange_type
                    ,stock_code
                    ,entrust_bs
                    ,entrust_amount
                    ,entrust_price
                    ,business_amount
                    ,cumulative_amount
                  FROM(SELECT
                        account_owner_id
                        ,side as entrust_bs
                        ,order_id as entrust_no
                        ,stock_code
                        ,max(entrust_time) as entrust_time
                        ,max(price) as entrust_price
                        ,sum(quantity) as entrust_amount
                        ,sum(cumulative_quantity) as business_amount
                        ,sum(case
                                when currency = 2 then {hk_rate} * cumulative_amount    -- 港币
                                when currency = 4 then {us_rate} * cumulative_amount    -- 美元
                                else cumulative_amount end) as cumulative_amount        -- 换算成沙特里亚尔
                      FROM {source_table05}
                      where entrust_type <> 3
                      and abs(cumulative_quantity) > 0
                      and ds >= '{us_trade_date}'
                      and trade_date = '{us_trade_date}'
                      GROUP BY account_owner_id,side,order_id,stock_code )a
            )bb ON aa.account_owner_id = bb.account_owner_id
        WHERE bb.account_owner_id is not null and bb.cumulative_amount > 1000000 * {us_rate}
        UNION ALL
        /*
        F. 單邊委托（買入或賣出）的次數超過 20 次
        */
        SELECT
            date_format(a.entrust_time,'yyyy-MM-dd') as curr_date
            ,date_format(a.entrust_time,'HH:mm:ss') as curr_time
            ,a.entrust_no
            ,a.account_owner_id as client_id
            ,a.entrust_bs
            ,'P' as  exchange_type
            ,a.stock_code
            ,a.entrust_price
            ,a.entrust_amount
            ,a.business_amount
            ,b.gear_cnt
            ,'' as client_id_2
            ,cast(0.00 as decimal)  as entrust_price_2
            ,'' as features
            ,'F' as exception_type
        FROM
        (
            SELECT
               account_owner_id
               ,side as entrust_bs
               ,stock_code
               ,entrust_time
               ,order_id as entrust_no
               ,price as entrust_price
               ,quantity as entrust_amount
               ,cumulative_quantity as business_amount
             FROM {source_table05}
             where entrust_type = 1
             and ds >= '{us_trade_date}'
             and side in ('1','2')      -- 1买,2卖
             and trade_date = '{us_trade_date}'
        ) a
        join
        (
            SELECT
                account_owner_id
                ,side as entrust_bs
                ,stock_code
                ,max(entrust_time) as entrust_time
                ,MAX(order_id) as entrust_no
                ,count(distinct order_id) as gear_cnt
            FROM {source_table05}
            where entrust_type = 1
            and ds >= '{us_trade_date}'
            and side in ('1','2')      -- 1买,2卖
            and trade_date = '{us_trade_date}'
            GROUP BY account_owner_id,side,stock_code
            HAVING count(distinct order_id)>20
        ) b
        on a.account_owner_id = b.account_owner_id and a.entrust_bs = b.entrust_bs and a.stock_code=b.stock_code and a.entrust_time=b.entrust_time
        UNION ALL
        /*
        G. 不同客戶下單委託的 ip address 是一樣 (買賣同一隻股票/股票期權)
        */
        SELECT  date_format(t.entrust_time,'yyyy-MM-dd') AS curr_date
               ,date_format(t.entrust_time,'HH:mm:ss')   AS curr_time
               ,t.entrust_no
               ,t.account_owner_id                       AS client_id
               ,t.entrust_bs
               ,'P'                                      AS exchange_type
               ,t.stock_code
               ,t.entrust_price
               ,t.entrust_amount
               ,t.business_amount
               ,0                                         AS gear_cnt
               ,NULL                                      AS client_id_2
               ,NULL                                      AS entrust_price_2
               ,t.ip                                      AS features
               ,'G'                                       AS type
        FROM
        (
            SELECT  entrust_time
                   ,order_id               AS entrust_no
                   ,account_owner_id
                   ,nvl(user_ip1,user_ip2) AS ip
                   ,side                   AS entrust_bs
                   ,stock_code
                   ,price                  AS entrust_price
                   ,quantity               AS entrust_amount
                   ,cumulative_quantity    AS business_amount
            FROM {source_table05}
            WHERE entrust_type = 1
            AND ds >= '{us_trade_date}'
            AND side IN ('1', '2')  -- 1买,2卖
            and stock_type in (32,8192) -- 32/8192分别为为美股股票/美股期权
            AND trade_date = '{us_trade_date}'
            AND nvl(user_ip1, user_ip2) is not null
        ) t
        INNER JOIN
        (
            SELECT  stock_code
                   ,nvl(user_ip1,user_ip2) AS ip
            FROM {source_table05}
            WHERE entrust_type = '1'
            AND ds >= '{us_trade_date}'
            AND trade_date = '{us_trade_date}'
            and stock_type in (32,8192) -- 32/8192分别为为美股股票/美股期权
            AND nvl(user_ip1, user_ip2) is not null
            GROUP BY  stock_code,nvl(user_ip1,user_ip2)
            HAVING COUNT(distinct account_owner_id) > 1    -- 至少两个客户子同一IP同一个股票上交易(不论买卖方向)
        )t1
        ON t.stock_code = t1.stock_code AND t.ip = t1.ip
        UNION ALL
        /*
        H. 客戶的登記地址是一樣 (買賣同一隻股票/股票期權)
        */
        SELECT
             date_format(b.entrust_time,'yyyy-MM-dd') as curr_date
            ,date_format(b.entrust_time,'HH:mm:ss') as curr_time
            ,b.entrust_no
            ,b.account_owner_id as client_id
            ,b.entrust_bs
            ,'P' as exchange_type
            ,b.stock_code
            ,b.entrust_price
            ,b.entrust_amount
            ,b.business_amount
            ,0 as gear_cnt
            ,c.account_owner_id as client_id_2
            ,c.entrust_price as entrust_price_2
            ,a.address as features
            ,'H' as exception_type
        FROM
        (SELECT
             t1.account_owner_id
            ,t2.account_owner_id as client_id2
            ,t1.address
            from(SELECT
                   member_id
                   ,bss_id as account_owner_id
                   ,home_address as address
                FROM {t_address_channel} 
                WHERE home_address <> ''
            ) t1
            INNER JOIN (
                SELECT
                    member_id
                    ,bss_id as account_owner_id
                    ,home_address as address
                FROM {t_address_channel}
                where home_address <> ''
            )t2
            on t1.address = t2.address
            WHERE nvl(t1.account_owner_id,'NULL') <> nvl(t2.account_owner_id,'NULL')
        ) a
        LEFT JOIN(SELECT
                       max(entrust_time) as entrust_time
                       ,max(order_id) as entrust_no
                       ,account_owner_id
                       ,side as entrust_bs
                       ,stock_code
                       ,max(price) as entrust_price
                       ,sum(quantity) as entrust_amount
                       ,sum(cumulative_quantity) as business_amount
                   FROM {source_table05}
                   where  ds >= '{us_trade_date}'
                   and trade_date = '{us_trade_date}'
                   and stock_type in (32,8192) -- 32/8192分别为为美股股票/美股期权
                   and abs(cumulative_quantity) > 0
                   GROUP BY account_owner_id,side,stock_code) b on a.account_owner_id = b.account_owner_id
        LEFT JOIN(SELECT
                       max(entrust_time) as entrust_time
                       ,max(order_id) as entrust_no
                       ,account_owner_id
                       ,side as entrust_bs
                       ,stock_code
                       ,max(price) as entrust_price
                       ,sum(quantity) as entrust_amount
                       ,sum(cumulative_quantity) as business_amount
                   FROM {source_table05}
                   where  ds >= '{us_trade_date}'
                   and trade_date = '{us_trade_date}'
                   and stock_type in (32,8192) -- 32/8192分别为为美股股票/美股期权
                   and abs(cumulative_quantity) > 0
                   GROUP BY account_owner_id,entrust_bs,stock_code) c on a.client_id2 = c.account_owner_id
        where b.entrust_bs = c.entrust_bs
        and b.stock_code= c.stock_code
        and b.account_owner_id is not null
        and c.account_owner_id is not null
        UNION ALL
        /*
        I. 有親屬關係 (買賣同一隻股票/股票期權)
        */
        SELECT
             date_format(a2.entrust_time,'yyyy-MM-dd') as curr_date
            ,date_format(a2.entrust_time,'HH:mm:ss') as curr_time
            ,a2.entrust_no
            ,a2.account_owner_id as client_id
            ,a2.entrust_bs
            ,'P' as exchange_type
            ,a2.stock_code
            ,a2.entrust_price
            ,a2.entrust_amount
            ,a2.business_amount
            ,0 as gear_cnt
            ,a3.account_owner_id as client_id_2
            ,a3.entrust_price as entrust_price_2
            ,a1.relate_type as features
            ,'I' as exception_type
        FROM(SELECT
                account_owner_id
                ,relate_account_owner_id
                ,case when relate_type = 0 then 'Superior and Subordinate'
                when relate_type = 1 then "Friend"
                when relate_type = 2 then "Spouse"
                when relate_type = 3 then "ShareHolder"
                when relate_type = 4 then "OtherFamily"
                else relate_type end as relate_type
            FROM {source_table07}
        )a1
        LEFT JOIN(
            SELECT
            max(entrust_time) as entrust_time
            ,max(order_id) as entrust_no
            ,account_owner_id
            ,side as entrust_bs
            ,stock_code
            ,max(price) as entrust_price
            ,sum(quantity) as entrust_amount
            ,sum(cumulative_quantity) as business_amount
            FROM {source_table05}
            where  ds >= '{us_trade_date}'
            and trade_date = '{us_trade_date}'
            and stock_type in (32,8192) -- 32/8192分别为为美股股票/美股期权
            and abs(cumulative_quantity) > 0
            GROUP BY account_owner_id,entrust_bs,stock_code
        )a2  on a1.account_owner_id = a2.account_owner_id
        LEFT JOIN(
            SELECT
            max(entrust_time) as entrust_time
            ,max(order_id) as entrust_no
            ,account_owner_id
            ,side as entrust_bs
            ,'P' as exchange_type
            ,stock_code
            ,max(price) as entrust_price
            ,sum(quantity) as entrust_amount
            ,sum(cumulative_quantity) as business_amount
            FROM {source_table05}
            where  ds >= '{us_trade_date}'
            and trade_date = '{us_trade_date}'
            and stock_type in (32,8192) -- 32/8192分别为为美股股票/美股期权
            and  abs(cumulative_quantity) > 0
            GROUP BY account_owner_id,side,'P',stock_code
        )a3
        on a1.relate_account_owner_id = a3.account_owner_id
        where a2.entrust_bs = a3.entrust_bs
        and a2.stock_code = a3.stock_code
        and a2.account_owner_id is not null
        and a3.account_owner_id is not null
    '''
    #美股可疑交易新增字段
    sql_Padd = f'''
    SELECT  /*+ COALESCE(2)  */
            a.curr_date
            ,a.curr_time
            ,a.entrust_no
            ,a.client_id
            ,a.entrust_bs
            ,a.exchange_type
            ,a.stock_code
            ,a.entrust_price
            ,a.entrust_amount
            ,a.business_amount
            ,a.gear_cnt
            ,a.client_id_2
            ,a.entrust_price_2
            ,a.features
            ,a.exception_type
            ,round(b.pre_close,3) as pre_close
            ,concat(round(a.entrust_price),':',round(b.pre_close,3)) as entrustVsPre
            ,cast(b.volume as decimal(20,2)) as volume
            ,concat(round(c.person_volume*100/b.volume,3),'%') as volume_ratio
            ,b.close
            ,round(b.turnover/b.volume,3) as ave_close
    FROM tmp_03 a
    left join
        (
            SELECT
                 stock_code
                ,max(last_price) as close
                ,max(pre_close)  as pre_close
                ,max(trade_date) as kline_date
                ,max(turnover)   as turnover
                ,max(volume)     as volume
                FROM {source_table06}
                WHERE ds = '{us_trade_date}'
                group by stock_code
        ) b
        on a.stock_code=b.stock_code
        left join
        (
            select
                account_owner_id
                ,stock_code
                ,sum(total_quantity) as person_volume  -- 客户当日股票成交总量(含买卖方向)
            FROM {t_personVolume}
            WHERE ds = '{us_trade_date}'
            and exchange_type = 'P'
            group by account_owner_id,stock_code
        ) c
        on a.client_id = c.account_owner_id  and a.stock_code = c.stock_code
    '''

    t_address_channel_white_list = f'''
    SELECT
            a.*
            ,b.biz_type
    FROM {t_address_channel} a
    left join (select * from {t_biz_access_control} where status = 1 and biz_type = '18') b on a.member_id = b.member_id  
    '''

    insert_sql=f'''
    INSERT OVERWRITE TABLE {target_table} partition(ds)
    SELECT /*+ COALESCE(2)  */
        '{execution_date}' as init_date
        ,t1.curr_date
        ,t1.curr_time
        ,t1.entrust_no
        ,t1.client_id
        ,t2.chinese_name as client_name
        ,t1.entrust_bs
        ,t1.stock_code
        ,t1.entrust_price
        ,t1.entrust_amount
        ,t1.business_amount
        ,t1.gear_cnt
        ,t1.exception_type
        ,t1.client_id_2
        ,t3.chinese_name as client_name_2
        ,t1.entrust_price_2
        ,t1.exchange_type
        ,t1.features
        ,current_timestamp
        ,current_timestamp
        ,t1.pre_close
        ,t1.entrustVsPre
        ,t1.volume
        ,t1.volume_ratio
        ,t1.close
        ,t1.ave_close
        ,t4.reg_channel
        ,t4.biz_type
        ,'{execution_date}' as ds
    FROM(
        select
            curr_date
            ,curr_time
            ,entrust_no
            ,client_id
            ,entrust_bs
            ,stock_code
            ,entrust_price
            ,entrust_amount
            ,business_amount
            ,gear_cnt
            ,exception_type
            ,client_id_2
            ,entrust_price_2
            ,exchange_type
            ,features
            ,pre_close
            ,entrustVsPre
            ,volume
            ,volume_ratio
            ,close
            ,ave_close
        from  tmp_judge
        union all
        select
            curr_date
            ,curr_time
            ,entrust_no
            ,client_id
            ,entrust_bs
            ,stock_code
            ,entrust_price
            ,entrust_amount
            ,business_amount
            ,gear_cnt
            ,exception_type
            ,client_id_2
            ,entrust_price_2
            ,exchange_type
            ,features
            ,pre_close
            ,entrustVsPre
            ,volume
            ,volume_ratio
            ,close
            ,ave_close
        from  tmp_Padd
        ) t1
        left join(select distinct account_owner_id, chinese_name from {source_table08} where ds='{execution_date}' and client_id is not null) t2  on t1.client_id = t2.account_owner_id
        left join(select distinct account_owner_id, chinese_name from {source_table08} where ds='{execution_date}' and client_id is not null) t3  on t1.client_id_2 = t3.account_owner_id
        left join tmp_white_list t4 on t1.client_id = t4.bss_id
    '''

    # 创建临时表
    if execution_date == str(trade_date):
        spark.sql(sql01).createOrReplaceTempView("tmp_01")
        spark.sql(sql_judge).createOrReplaceTempView("tmp_judge")
        spark.sql(sql03).createOrReplaceTempView("tmp_03")
        spark.sql(sql_Padd).createOrReplaceTempView("tmp_Padd")
        spark.sql(t_address_channel_white_list).createOrReplaceTempView("tmp_white_list")



        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")
        spark.sql(insert_sql)
    else:
        print("非交易日，跳过。。。")
        pass




if __name__ == '__main__':
    main()