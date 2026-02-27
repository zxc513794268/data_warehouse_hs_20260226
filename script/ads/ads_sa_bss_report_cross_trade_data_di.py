#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_cross_trade_data_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : sahm-No.13/88 report,Short selling penalty interest
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2023-03-02
# Data Source           : dws_sas_trd_client_fund_jour_di,dws_sas_pty_account_base_info_di,dim_sa_pub_trade_date_df,dim_sa_pub_settle_exchange_rate_df
# Log                   :
#**************************************************************************************************

from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_cross_trade_data_di").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####
  
#defined variable  
    last_date = str(sys.argv[1])
    target_table = 'ads_sa_bss_report_cross_trade_data_di' 
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    t_dws_client_success_entrust = 'dws_sas_trd_client_success_entrust_di'
    t_dws_account_base_info = 'dws_sas_pty_account_base_info_di'
    t_dim_trade_date = 'dim_sa_pub_trade_date_df'
    t_dim_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'
    t_dim_pub_stock_basic_inf = 'dim_sa_pub_stock_basic_inf_df'

#Query variable
			
    last_trade_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_dim_trade_date} where trade_date < '{last_date}' and sa_trade_status <> 0 ").collect()[0].trade_date
    last_last_trade_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_dim_trade_date} where trade_date < '{last_trade_date}' and sa_trade_status <> 0 ").collect()[0].trade_date

####=========================================================================SQL==========================================================================================####  
 
	# Report No. 13 includes all these, is it possible to directly include Report No. 88 in Report No. 13? Report No. 13 has transfer_biz_type in (86,196,121,198) and No. 88 is transfer_biz_type in (196,198)
    tmp_gtl_ads_sa_bss_report_cross_trade_data_di_00 = f"""
    select
        id,
        stock_id,                                                                 --bigint
        account_owner_id,                                                         --客户id bigint
        party_id as broker_id,                                                    --券商席位号 bigint
        market,                                                                   --市场 int
        exchange_type,                                                            --由market转换 1:K 2:P 4:TV 8:SA else:market string
        stock_code,                                                               --证券代码 string
        stock_name,                                                               --证券名称 string
        money_type,                                                               --货币 int
        currency,                                                                 --money_type 1:CNY 2:HKD 3:USD 4:SGD 16:MYR 32:SRA else:money_type string
        trade_date,                                                               --交易日期 string
        substr(transact_time,12,8)                        as trade_time,          --时间 string
        order_id,                                                                 --订单号 bigint
        entrust_id,                                                               --委托号 bigint
        trade_view_id,                                                            --合单id bigint
        order_id_to_party,	                                                       --string	委托订单ID(委托订单ID，我方发起的订单ID)
        order_id_from_party,	                                                   --string	订单ID（OCG执行的订单ID，由party方发起的订单ID）
        order_id_from_party2,	                                                   --string	交易所给的tardeId
        trade_match_id_from_party,                                                --string	港交所关联匹配编号，同清算关联
        entrust_Side                                      as buy_sell,            --买卖方向 委托类型(1:买；2:卖；3:买入平仓；4:卖空开仓) int
        quantity,                                                                 --成交数量 bigint
        price,                                                                    --成交价格 decimal(22,8)
        counter_party_id                                  as corr_broker_id,      --对手方席位号 bigint
        price_entrust_limit                               as price_entrust_limit, --委托属性
        (if(price_entrust_limit in (9, 7, 12, 13), 2, 1)) as match_method,        --匹配方式 int
        internal_cross                                    as cross_trade,         --交叉盘 int
        fund_account,--资金号 string
        entrust_way                                       as platform,            --下单平台 bigint
        order_status,                                                             --委托状态 int
        ds
    -- from sahm_dwd.dwd_sas_trd_all_security_success_entrust_di
    from {dws}.{t_dws_client_success_entrust}
    where ds <='{last_date}'
      and ds >='{last_trade_date}'
      and nvl(trade_match_id_from_party,'')!=''
      and nvl(trade_match_id_from_party,'0')!='0'
      and market = 8
      and (status not in (7,-99) and type <> 2) --订单状态
    ;
    """
    tmp_gtl_ads_sa_bss_report_cross_trade_data_di_02 = f"""
    select trade_date,
         trade_match_id_from_party,
         count(1) as cnt
    from tmp_gtl_ads_sa_bss_report_cross_trade_data_di_00
    group by trade_date,trade_match_id_from_party
    having count(1) >= 2
    ;
    """
    tmp_ads_sa_bss_report_cross_trade_data_di =f"""
    select
        t1.ds as init_date,---
        concat(t1.id,'-',t1.market) as report_uuid,
        t1.broker_id, --券商席位号 bigint
        t1.market, --市场 int
        t1.exchange_type, --由market转换 1:K 2:P 4:TV 8:SA else:market string
        t1.stock_code, --证券代码 string
        t1.stock_name, --证券名称 string
        t4.stock_name_en,
        t4.stock_name_sa,
        t1.money_type, --货币 int
        t1.currency, --money_type 1:CNY 2:HKD 3:USD 4:SGD 16:MYR 32:SRA else:money_type string
        t1.trade_date, --交易日期 string
        t1.trade_time, --时间 string
        t1.order_id, --订单号 bigint
        t1.entrust_id, --委托号 bigint
        t1.trade_view_id, --合单id bigint
        t1.order_id_to_party,--string	委托订单ID(委托订单ID，我方发起的订单ID)
        t1.order_id_from_party,--string	订单ID（OCG执行的订单ID，由party方发起的订单ID）
        t1.order_id_from_party2,--string	交易所给的tardeId
        t1.trade_match_id_from_party, --string	港交所关联匹配编号，同清算关联
        t1.buy_sell,--买卖方向 委托类型(1:买；2:卖；3:买入平仓；4:卖空开仓) int
        t1.quantity, --成交数量 bigint
        t1.price, --成交价格 decimal(22,8)
        t1.corr_broker_id, --对手方席位号 bigint
        t1.price_entrust_limit, --委托属性
        t1.match_method, --匹配方式 int
        t1.cross_trade, --交叉盘 int
        t1.account_owner_id,
        t1.fund_account,--资金号 string
        t3.english_name as client_name, --客户姓名
        t3.chinese_name as client_name_cn, --客户姓名
        t1.platform, --下单平台 bigint
        t1.order_status, --委托状态 int
        'system' as created_by,
        'system' as updated_by,
        current_timestamp() as created_time,
        current_timestamp() as updated_time,
        t1.ds as ds
    from tmp_gtl_ads_sa_bss_report_cross_trade_data_di_00 t1
    inner join tmp_gtl_ads_sa_bss_report_cross_trade_data_di_02 t2
    on t1.trade_match_id_from_party = t2.trade_match_id_from_party and t1.trade_date = t2.trade_date
    left join (
    	select ds,
    		account_owner_id, --string
    		client_id, --恒生号 string
    		fund_account, --恒生资金号 string
    		english_name, --英文名 string
    		chinese_name --中文名
    	from {dws}.{t_dws_account_base_info} --每天全量
    	where ds <='{last_date}'
          and ds >='{last_trade_date}'
    ) t3
    on t1.account_owner_id=t3.account_owner_id
    and t1.fund_account=t3.fund_account and t1.ds = t3.ds
    left join (
    	select ds,
    		stock_code, --string
    		stock_name,
    		stock_name_tc,--sa_name
    		stock_name_en,
    		stock_name_sa,
    		exchange_type
    	from {dim}.{t_dim_pub_stock_basic_inf} --每天全量
       where ds <= '{last_date}'
         and ds >= '{last_trade_date}'
    ) t4
    on t1.stock_code = t4.stock_code 
    and t1.exchange_type = t4.exchange_type and t1.ds = t4.ds
    ;
    """

####==========================================================================Code===========================================================================================####
    # Create temporary view
    spark.sql(tmp_gtl_ads_sa_bss_report_cross_trade_data_di_00).createOrReplaceTempView("tmp_gtl_ads_sa_bss_report_cross_trade_data_di_00")
    spark.sql(tmp_gtl_ads_sa_bss_report_cross_trade_data_di_02).createOrReplaceTempView("tmp_gtl_ads_sa_bss_report_cross_trade_data_di_02")
        
    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")		
    spark.sql(f"insert overwrite table {ads}.{target_table} partition(ds)"
              + "\n"
              + tmp_ads_sa_bss_report_cross_trade_data_di)

if __name__ == '__main__':
    main()
