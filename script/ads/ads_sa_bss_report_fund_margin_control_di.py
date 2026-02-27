# !/usr/bin/python
# -*- coding: utf-8 -*-
# **************************************************************************************************
# Program Name          : ads_sa_bss_report_fund_margin_control_di.py
# Program Version       : V1.00
# Function Description  : ads_report_script
# Business Description  : sahm 风控项目
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : wind.wang
# Create Date           : 2023-11-15
# Data Source           :
# LOG                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime


def execute(ds, spark):
    ####===================================================================Environment========================================================================================####
    ##spark = SparkSession.builder.appName("ads_sa_bss_report_fund_margin_control_di").enableHiveSupport().getOrCreate()
    ####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'

    strDs = ds.replace("-", "")

    sa_ds1_dict = spark.sql(
        f"""select trade_date from sahm_dim.dim_sa_pub_trade_date_df where trade_date<'{ds}' and sa_trade_status + us_trade_status  > 0 order by trade_date desc limit 1""").collect()[
        0].asDict()
    ds1 = sa_ds1_dict["trade_date"]
    sa_ds2_dict = spark.sql(
        f"""select trade_date from sahm_dim.dim_sa_pub_trade_date_df where trade_date<'{ds1}' and  sa_trade_status + us_trade_status  > 0 order by trade_date desc limit 1""").collect()[
        0].asDict()
    ds2 = sa_ds2_dict["trade_date"]

    us_ds1_dict = spark.sql(
        f"""select trade_date from sahm_dim.dim_sa_pub_trade_date_df where trade_date<'{ds}' and sa_trade_status + us_trade_status  > 0 order by trade_date desc limit 1""").collect()[
        0].asDict()
    us_ds1 = us_ds1_dict["trade_date"]
    us_ds2_dict = spark.sql(
        f"""select trade_date from sahm_dim.dim_sa_pub_trade_date_df where trade_date<'{us_ds1}' and  sa_trade_status + us_trade_status  > 0 order by trade_date desc limit 1""").collect()[
        0].asDict()
    us_ds2 = us_ds2_dict["trade_date"]

    option_short_value_dict = spark.sql(f"""select
      valve_value as value_option_short
    FROM
      sahm_dwd.dwd_sas_agt_control_valve_di
    where
      id = 200907  and ds = '{ds}' """).collect()[0].asDict()
    option_short_value = option_short_value_dict["value_option_short"]

    option_long_value_dict = spark.sql(f"""select
      valve_value as vale_option_long
    FROM
      sahm_dwd.dwd_sas_agt_control_valve_di
    where
      id = 200906  and ds = '{ds}' """).collect()[0].asDict()
    option_long_value = option_long_value_dict["vale_option_long"]

    wrnt_value_dict = spark.sql(f"""select
      valve_value as value_wrnt
    FROM
      sahm_dwd.dwd_sas_agt_control_valve_di
    where
      id = 200910  and ds = '{ds}' """).collect()[0].asDict()
    wrnt_value = wrnt_value_dict["value_wrnt"]

    add_margin_line_dict = spark.sql(f"""select
      valve_value as add_margin_line
    FROM
      sahm_dwd.dwd_sas_agt_control_valve_di
    where
      id = 200015  and ds = '{ds}' """).collect()[0].asDict()
    add_margin_line = add_margin_line_dict["add_margin_line"]

    close_line_dict = spark.sql(f"""select
      valve_value
    FROM
      sahm_dwd.dwd_sas_agt_control_valve_di
    where
      id = 200017
      and ds = '{ds}' """).collect()[0].asDict()
    close_line = close_line_dict["valve_value"]

    t_target = 'ads_sa_bss_report_fund_margin_control_di'

    sql = f"""
insert overwrite table temp.{t_target} partition(ds='{ds}')
select
  init_date
  ,init_date as trade_date
  ,client_id
  ,fund_account
  ,money_type
  ,account_owner_id
  ,fund_account as asset_account_id
  ,money_account_category
  ,mobile
  ,org_flag
  ,base_money_account_id
  ,english_name
  ,ae_code
  ,credit_limit
  ,trade_limit
  ,last_trade_date
  ,outstanding_bal
  ,market_value
  ,trading_amount
  ,long_market_value
  ,long_option_value
  ,short_market_value
  ,short_option_value
  ,short_stock_margin_keep_amount
  ,long_stock_margin_keep_amount
  ,long_option_margin_keep_amount
  ,short_option_margin_keep_amount
  ,exposure
  ,nav
  ,margin_init_amount
  ,margin_keep_amount
  ,margin_call
  ,margin_value
  ,risk_ratio
  ,mv
  ,days_of_outstanding_margin_call
  ,case
   when margin_mode != 1 then case when outstanding_bal < 0 then case when days_of_outstanding_call_t1 is null or days_of_outstanding_call_t1 = 0 then 1 else days_of_outstanding_call_t1 + datediff('{ds}',yes_day) end  else 0 end
   else
       case
       when mv <  {add_margin_line}  and mv > {close_line} then case when days_of_outstanding_call_t1 is null or days_of_outstanding_call_t1 = 0 then 1 else days_of_outstanding_call_t1 + datediff('{ds}',yes_day) end
       when mv < {close_line} then case when days_of_outstanding_call_t1 is null or days_of_outstanding_call_t1 = 0 then 1 else days_of_outstanding_call_t1 + datediff('{ds}',yes_day) end
       else 0
       end
    end as days_of_outstanding_call
  ,case
   when margin_mode != 1 then case when outstanding_bal < 0 then case when close_nature_days_t1 is null or close_nature_days_t1 = 0 then 1 else close_nature_days_t1 + datediff('{ds}',yes_day) end  else 0 end
   else
       case
       when mv <  {add_margin_line}  and mv > {close_line} then 0
       when mv < {close_line} then case when close_nature_days_t1 is null or close_nature_days_t1 = 0 then 1 else close_nature_days_t1 + datediff('{ds}',yes_day) end
       else 0
       end
    end as close_nature_days
  ,inflated_share
  ,forecasted_risk_ratio
  ,forecasted_loan
  ,forecasted_margin_call
  ,acc_int
  ,short_sell_int
  ,dividend_payable
  ,case when money_type = 'SAR'
        then 0
        else case
             when current_balance >= 0 then least(current_balance - (abs(short_market_value + short_option_value) + short_margin_keep_amount), 0)
             else (abs(short_market_value + short_option_value) + short_margin_keep_amount)
             end
   end  as cash_shortfall
  ,total_reduced_im
  ,total_reduced_mm
  ,trade_date_t1
  ,credit_limit_t1
  ,trade_limit_t1
  ,last_trade_date_t1
  ,outstanding_bal_t1
  ,trading_amount_t1
  ,long_market_value_t1
  ,long_option_value_t1
  ,short_market_value_t1
  ,short_option_value_t1
  ,exposure_t1
  ,nav_t1
  ,margin_init_amount_t1
  ,margin_keep_amount_t1
  ,margin_call_t1
  ,margin_value_t1
  ,risk_ratio_t1
  ,mv_t1
  ,days_of_outstanding_margin_call_t1
  ,days_of_outstanding_call_t1
  ,close_nature_days_t1
  ,inflated_share_t1
  ,forecasted_risk_ratio_t1
  ,forecasted_loan_t1
  ,forecasted_margin_call_t1
  ,acc_int_t1
  ,short_sell_int_t1
  ,dividend_payable_t1
  ,cash_shortfall_t1
  ,total_reduced_im_t1
  ,total_reduced_mm_t1
  ,trade_date_t2
  ,credit_limit_t2
  ,trade_limit_t2
  ,last_trade_date_t2
  ,outstanding_bal_t2
  ,trading_amount_t2
  ,long_market_value_t2
  ,long_option_value_t2
  ,short_market_value_t2
  ,short_option_value_t2
  ,exposure_t2
  ,nav_t2
  ,margin_init_amount_t2
  ,margin_keep_amount_t2
  ,margin_call_t2
  ,margin_value_t2
  ,risk_ratio_t2
  ,mv_t2
  ,days_of_outstanding_margin_call_t2
  ,days_of_outstanding_call_t2
  ,close_nature_days_t2
  ,inflated_share_t2
  ,forecasted_risk_ratio_t2
  ,forecasted_loan_t2
  ,forecasted_margin_call_t2
  ,acc_int_t2
  ,short_sell_int_t2
  ,dividend_payable_t2
  ,cash_shortfall_t2
  ,total_reduced_im_t2
  ,total_reduced_mm_t2
  ,case when margin_mode != 1 and outstanding_bal < 0 then case when overdue_day_1 is not null and overdue_day_1 != '' then overdue_day_1 else '{ds}' end
        else ''
   end as overdue_day
from(
  select
    fund_inf.client_id
    ,fund_inf.init_date
    ,fund_inf.fund_account
    ,fund_inf.money_type
    ,fund_inf.account_owner_id
    ,fund_inf.money_account_category as money_account_category
    ,fund_inf.margin_mode as margin_mode
    ,account_info.org_flag as org_flag
    ,case when fund_inf.money_type = 'SAR' then '{ds1}' else '{us_ds1}' end as yes_day
    ,user_info.mobile as mobile
    ,fund_inf.base_money_account_id
    ,account_info.english_name as english_name
    ,user_info.adviser_id as ae_code
    ,fund_inf.margin_limit as credit_limit
    ,fund_inf.credit_limit as trade_limit
    ,fund_inf.margin_status as margin_status
    ,case when trade_info.trade_num is not null and trade_info.trade_num > 0 then trade_info.trade_date
      else t1_fund_inf.last_trade_date
      end as last_trade_date
    ,fund_inf.current_balance  as current_balance
    ,fund_inf.current_balance as outstanding_bal
    ,nvl(trade_info.trading_amount,0) as trading_amount
    ,nvl(stock_inf.long_market_value,0)  as long_market_value
    ,nvl(stock_inf.long_option_value,0)  as long_option_value
    ,nvl(stock_inf.short_market_value,0)  as short_market_value
    ,nvl(stock_inf.short_option_value,0)  as short_option_value
    ,nvl(stock_inf.short_option_value,0)  as long_wrnt_value
    ,nvl(stock_inf.short_option_value,0)  as long_stock_value
    ,nvl(stock_inf.short_option_value,0)  as short_wrnt_value
    ,nvl(stock_margin.exposure,0)  as exposure
    ,nvl(stock_inf.margin_init_amount,0) as margin_init_amount
    ,nvl(stock_inf.margin_keep_amount,0) as margin_keep_amount
    ,nvl(stock_inf.short_margin_keep_amount,0) as short_margin_keep_amount
    ,nvl(short_stock_margin_keep_amount,0) as short_stock_margin_keep_amount
    ,nvl(long_stock_margin_keep_amount,0) as long_stock_margin_keep_amount
    ,nvl(long_option_margin_keep_amount,0) as long_option_margin_keep_amount
    ,nvl(short_option_margin_keep_amount,0) as short_option_margin_keep_amount
    ,fund_inf.nav_int as nav
    ,nvl(stock_inf.market_value,0) as market_value
    ,nvl(fund_inf.margin_call,0) as margin_call
    ,0 as margin_value
    ,account_info.risk_ratio
    ,case
       when (abs(nvl(stock_inf.margin_init_amount,0)) + abs(nvl(stock_inf.corp_action_init_margin,0)) - (abs(nvl(stock_inf.margin_keep_amount,0)) + abs(nvl(stock_inf.corp_action_mainten_margin,0))))  = 0
       then case
            when (fund_inf.nav_int + nvl(stock_inf.corp_action_value,0) - (abs(nvl(stock_inf.margin_keep_amount,0)) + abs(nvl(stock_inf.corp_action_mainten_margin,0))) + fund_inf.inflated_amount) < 0
            then -99999999
            when (fund_inf.nav_int + nvl(stock_inf.corp_action_value,0) - (abs(nvl(stock_inf.margin_keep_amount,0)) + abs(nvl(stock_inf.corp_action_mainten_margin,0))) + fund_inf.inflated_amount) = 0
            then 99999999
            else 99999999
            end
       else (fund_inf.nav_int + nvl(stock_inf.corp_action_value,0) - (abs(nvl(stock_inf.margin_keep_amount,0)) + abs(nvl(stock_inf.corp_action_mainten_margin,0))) + fund_inf.inflated_amount) / (abs(nvl(stock_inf.margin_init_amount,0)) + abs(nvl(stock_inf.corp_action_init_margin,0)) - (abs(nvl(stock_inf.margin_keep_amount,0)) + abs(nvl(stock_inf.corp_action_mainten_margin,0))))
     end as mv
    ,case when margin_mode != 1 then
            case when fund_inf.current_balance < 0 then case when t1_fund_inf.days_of_outstanding_margin_call is null or t1_fund_inf.days_of_outstanding_margin_call = 0 then 1 else t1_fund_inf.days_of_outstanding_margin_call + datediff('{ds}',case when fund_inf.money_type = 'SAR' then '{ds1}' else '{us_ds1}' end) end  else 0 end
          else
            case when account_info.risk_ratio < control_valve_call.value_call then case when t1_fund_inf.days_of_outstanding_margin_call is null or t1_fund_inf.days_of_outstanding_margin_call = 0 then 1 else t1_fund_inf.days_of_outstanding_margin_call + datediff('{ds}',case when fund_inf.money_type = 'SAR' then '{ds1}' else '{us_ds1}' end) end  else 0 end
     end as days_of_outstanding_margin_call
    ,fund_inf.inflated_amount as inflated_share
    ,option_risk.after_risk_ratio as forecasted_risk_ratio
    ,option_risk.after_debt_amount as forecasted_loan
    ,option_risk.after_margin_call as forecasted_margin_call
    ,fund_inf.penalty as acc_int
    ,fund_inf.short_penalty as short_sell_int
    ,nvl(customer_equity.dividend_money, 0) as dividend_payable
    ,0 as total_reduced_im
    ,0 as total_reduced_mm
    ,control_valve_call.value_call as value_call
    ,control_valve_close.value_close as value_close
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.trade_date                      else fund_inf_t1_us.trade_date                      end   as trade_date_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.credit_limit                    else fund_inf_t1_us.credit_limit                    end   as credit_limit_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.trade_limit                     else fund_inf_t1_us.trade_limit                     end   as trade_limit_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.last_trade_date                 else fund_inf_t1_us.last_trade_date                 end   as last_trade_date_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.outstanding_bal                 else fund_inf_t1_us.outstanding_bal                 end   as outstanding_bal_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.trading_amount                  else fund_inf_t1_us.trading_amount                  end   as trading_amount_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.long_market_value               else fund_inf_t1_us.long_market_value               end   as long_market_value_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.long_option_value               else fund_inf_t1_us.long_option_value               end   as long_option_value_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.short_market_value              else fund_inf_t1_us.short_market_value              end   as short_market_value_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.short_option_value              else fund_inf_t1_us.short_option_value              end   as short_option_value_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.exposure                        else fund_inf_t1_us.exposure                        end   as exposure_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.nav                             else fund_inf_t1_us.nav                             end   as nav_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.margin_init_amount              else fund_inf_t1_us.margin_init_amount              end   as margin_init_amount_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.margin_keep_amount              else fund_inf_t1_us.margin_keep_amount              end   as margin_keep_amount_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.margin_call                     else fund_inf_t1_us.margin_call                     end   as margin_call_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.margin_value                    else fund_inf_t1_us.margin_value                    end   as margin_value_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.risk_ratio                      else fund_inf_t1_us.risk_ratio                      end   as risk_ratio_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.mv                              else fund_inf_t1_us.mv                              end   as mv_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.days_of_outstanding_margin_call else fund_inf_t1_us.days_of_outstanding_margin_call end   as days_of_outstanding_margin_call_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.days_of_outstanding_call        else fund_inf_t1_us.days_of_outstanding_call        end   as days_of_outstanding_call_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.close_nature_days               else fund_inf_t1_us.close_nature_days               end   as close_nature_days_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.inflated_share                  else fund_inf_t1_us.inflated_share                  end   as inflated_share_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.forecasted_risk_ratio           else fund_inf_t1_us.forecasted_risk_ratio           end   as forecasted_risk_ratio_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.forecasted_loan                 else fund_inf_t1_us.forecasted_loan                 end   as forecasted_loan_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.forecasted_margin_call          else fund_inf_t1_us.forecasted_margin_call          end   as forecasted_margin_call_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.acc_int                         else fund_inf_t1_us.acc_int                         end   as acc_int_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.short_sell_int                  else fund_inf_t1_us.short_sell_int                  end   as short_sell_int_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.dividend_payable                else fund_inf_t1_us.dividend_payable                end   as dividend_payable_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.cash_shortfall                  else fund_inf_t1_us.cash_shortfall                  end   as cash_shortfall_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.total_reduced_im                else fund_inf_t1_us.total_reduced_im                end   as total_reduced_im_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.total_reduced_mm                else fund_inf_t1_us.total_reduced_mm                end   as total_reduced_mm_t1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t1.overdue_day                     else fund_inf_t1_us.overdue_day                     end   as overdue_day_1
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.trade_date                      else fund_inf_t2_us.trade_date                      end      as trade_date_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.credit_limit                    else fund_inf_t2_us.credit_limit                    end   as credit_limit_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.trade_limit                     else fund_inf_t2_us.trade_limit                     end   as trade_limit_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.last_trade_date                 else fund_inf_t2_us.last_trade_date                 end   as last_trade_date_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.outstanding_bal                 else fund_inf_t2_us.outstanding_bal                 end   as outstanding_bal_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.trading_amount                  else fund_inf_t2_us.trading_amount                  end   as trading_amount_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.long_market_value               else fund_inf_t2_us.long_market_value               end   as long_market_value_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.long_option_value               else fund_inf_t2_us.long_option_value               end   as long_option_value_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.short_market_value              else fund_inf_t2_us.short_market_value              end   as short_market_value_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.short_option_value              else fund_inf_t2_us.short_option_value              end   as short_option_value_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.exposure                        else fund_inf_t2_us.exposure                        end   as exposure_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.nav                             else fund_inf_t2_us.nav                             end   as nav_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.margin_init_amount              else fund_inf_t2_us.margin_init_amount              end   as margin_init_amount_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.margin_keep_amount              else fund_inf_t2_us.margin_keep_amount              end   as margin_keep_amount_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.margin_call                     else fund_inf_t2_us.margin_call                     end   as margin_call_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.margin_value                    else fund_inf_t2_us.margin_value                    end   as margin_value_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.risk_ratio                      else fund_inf_t2_us.risk_ratio                      end   as risk_ratio_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.mv                              else fund_inf_t2_us.mv                              end   as mv_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.days_of_outstanding_margin_call else fund_inf_t2_us.days_of_outstanding_margin_call end   as days_of_outstanding_margin_call_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.days_of_outstanding_call        else fund_inf_t2_us.days_of_outstanding_call        end   as days_of_outstanding_call_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.close_nature_days               else fund_inf_t2_us.close_nature_days               end   as close_nature_days_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.inflated_share                  else fund_inf_t2_us.inflated_share                  end   as inflated_share_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.forecasted_risk_ratio           else fund_inf_t2_us.forecasted_risk_ratio           end   as forecasted_risk_ratio_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.forecasted_loan                 else fund_inf_t2_us.forecasted_loan                 end   as forecasted_loan_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.forecasted_margin_call          else fund_inf_t2_us.forecasted_margin_call          end   as forecasted_margin_call_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.acc_int                         else fund_inf_t2_us.acc_int                         end   as acc_int_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.short_sell_int                  else fund_inf_t2_us.short_sell_int                  end   as short_sell_int_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.dividend_payable                else fund_inf_t2_us.dividend_payable                end   as dividend_payable_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.cash_shortfall                  else fund_inf_t2_us.cash_shortfall                  end   as cash_shortfall_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.total_reduced_im                else fund_inf_t2_us.total_reduced_im                end   as total_reduced_im_t2
    ,case when fund_inf.money_type = 'SAR' then fund_inf_t2.total_reduced_mm                else fund_inf_t2_us.total_reduced_mm                end   as total_reduced_mm_t2
  from(
    select
      client_id
      ,fund_account
      ,account_owner_id
      ,base_money_account_id
      ,money_type
      ,current_balance
      ,inflated_amount
      ,credit_limit
      ,margin_limit
      ,margin_call_penalty as margin_call
      ,balance_log_date
      ,init_date
      ,margin_status
      ,penalty
      ,short_penalty
      ,money_account_category
      ,margin_mode
      ,nav_int
    FROM
      sahm_dws.dws_sas_ast_client_fund_inf_di fund_inf
    where
      ds = '{ds}'
  ) fund_inf

  left join(
    select
      client_id
      ,fund_account
      ,account_owner_id
      ,base_money_account_id
      ,money_type
      ,trade_date
      ,credit_limit
      ,trade_limit
      ,last_trade_date
      ,outstanding_bal
      ,trading_amount
      ,long_market_value
      ,long_option_value
      ,short_market_value
      ,short_option_value
      ,exposure
      ,nav
      ,margin_init_amount
      ,margin_keep_amount
      ,margin_call
      ,margin_value
      ,risk_ratio
      ,mv
      ,days_of_outstanding_margin_call
      ,days_of_outstanding_call
      ,close_nature_days
      ,inflated_share
      ,forecasted_risk_ratio
      ,forecasted_loan
      ,forecasted_margin_call
      ,acc_int
      ,short_sell_int
      ,dividend_payable
      ,cash_shortfall
      ,total_reduced_im
      ,total_reduced_mm
      ,overdue_day
    FROM
      sahm_ads.ads_sa_bss_report_fund_margin_control_di
    where
      ds = '{ds1}'
      and money_type = 'SAR'
  ) fund_inf_t1
  on
    fund_inf.fund_account = fund_inf_t1.fund_account
    and fund_inf.money_type = fund_inf_t1.money_type
  left join(
    select
      client_id
      ,fund_account
      ,account_owner_id
      ,base_money_account_id
      ,money_type
      ,trade_date
      ,credit_limit
      ,trade_limit
      ,last_trade_date
      ,outstanding_bal
      ,trading_amount
      ,long_market_value
      ,long_option_value
      ,short_market_value
      ,short_option_value
      ,exposure
      ,nav
      ,margin_init_amount
      ,margin_keep_amount
      ,margin_call
      ,margin_value
      ,risk_ratio
      ,mv
      ,days_of_outstanding_margin_call
      ,days_of_outstanding_call
      ,close_nature_days
      ,inflated_share
      ,forecasted_risk_ratio
      ,forecasted_loan
      ,forecasted_margin_call
      ,acc_int
      ,short_sell_int
      ,dividend_payable
      ,cash_shortfall
      ,total_reduced_im
      ,total_reduced_mm
    FROM
      sahm_ads.ads_sa_bss_report_fund_margin_control_di
    where
      ds = '{ds2}'
      and money_type = 'SAR'
  ) fund_inf_t2
  on
    fund_inf.fund_account = fund_inf_t2.fund_account
    and fund_inf.money_type = fund_inf_t2.money_type
  left join(
    select
      client_id
      ,fund_account
      ,account_owner_id
      ,base_money_account_id
      ,money_type
      ,trade_date
      ,credit_limit
      ,trade_limit
      ,last_trade_date
      ,outstanding_bal
      ,trading_amount
      ,long_market_value
      ,long_option_value
      ,short_market_value
      ,short_option_value
      ,exposure
      ,nav
      ,margin_init_amount
      ,margin_keep_amount
      ,margin_call
      ,margin_value
      ,risk_ratio
      ,mv
      ,days_of_outstanding_margin_call
      ,days_of_outstanding_call
      ,close_nature_days
      ,inflated_share
      ,forecasted_risk_ratio
      ,forecasted_loan
      ,forecasted_margin_call
      ,acc_int
      ,short_sell_int
      ,dividend_payable
      ,cash_shortfall
      ,total_reduced_im
      ,total_reduced_mm
      ,overdue_day
    FROM
      sahm_ads.ads_sa_bss_report_fund_margin_control_di
    where
      ds = '{us_ds1}'
      and money_type = 'USD'
  ) fund_inf_t1_us
  on
    fund_inf.fund_account = fund_inf_t1_us.fund_account
    and fund_inf.money_type = fund_inf_t1_us.money_type
left join(
    select
      client_id
      ,fund_account
      ,account_owner_id
      ,base_money_account_id
      ,money_type
      ,trade_date
      ,credit_limit
      ,trade_limit
      ,last_trade_date
      ,outstanding_bal
      ,trading_amount
      ,long_market_value
      ,long_option_value
      ,short_market_value
      ,short_option_value
      ,exposure
      ,nav
      ,margin_init_amount
      ,margin_keep_amount
      ,margin_call
      ,margin_value
      ,risk_ratio
      ,mv
      ,days_of_outstanding_margin_call
      ,days_of_outstanding_call
      ,close_nature_days
      ,inflated_share
      ,forecasted_risk_ratio
      ,forecasted_loan
      ,forecasted_margin_call
      ,acc_int
      ,short_sell_int
      ,dividend_payable
      ,cash_shortfall
      ,total_reduced_im
      ,total_reduced_mm
    FROM
      sahm_ads.ads_sa_bss_report_fund_margin_control_di
    where
      ds = '{us_ds2}'
      and money_type = 'USD'
  ) fund_inf_t2_us
  on
    fund_inf.fund_account = fund_inf_t2_us.fund_account
    and fund_inf.money_type = fund_inf_t2_us.money_type
  left join (
    select
      english_name
      ,client_id
      ,account_owner_id
      ,fund_account
      ,risk_ratio
      ,money_account_category
      ,org_flag
    from
      sahm_dws.dws_sas_pty_account_base_info_di
    where
      ds = '{ds}'
  ) account_info
  on
    fund_inf.client_id = account_info.client_id
    and fund_inf.account_owner_id = account_info.account_owner_id
    and fund_inf.fund_account = account_info.fund_account
  left join (
    select
      client_id
      ,bss_id
      ,adviser_id
      ,default.sahm_decrypt_platform(mobile) as mobile
    from
      sahm_dws.dws_sas_pty_user_info_df
  ) user_info
  ON
    fund_inf.client_id = user_info.client_id
    and fund_inf.account_owner_id = user_info.bss_id
  left join (
    select
      client_id
      ,account_owner_id
      ,fund_account
      ,money_type
      ,count(*) as trade_num
      ,max(trade_date) as trade_date
      ,sum(case when entrust_bs in (1,3) then clear_balance * -1 else clear_balance end ) as trading_amount
    FROM
      sahm_dws.dws_sas_trd_client_trade_success_detail_di
    where
      ds = '{ds}'
      and status not in (7,-99)
    group by
      client_id
      ,account_owner_id
      ,fund_account
      ,money_type
  ) trade_info
  ON
    fund_inf.client_id = trade_info.client_id
    and fund_inf.account_owner_id = trade_info.account_owner_id
    and fund_inf.fund_account = trade_info.fund_account
    and fund_inf.money_type = trade_info.money_type
  left join (
    select
      client_id
      ,fund_account
      ,account_owner_id
      ,base_money_account_id
      ,money_type
      ,last_trade_date
      ,days_of_outstanding_margin_call
    from
      sahm_ads.ads_sa_bss_report_fund_margin_control_di
    where
      ds = '{ds1}'
  ) t1_fund_inf
  on
    fund_inf.client_id = t1_fund_inf.client_id
    and fund_inf.account_owner_id = t1_fund_inf.account_owner_id
    and fund_inf.fund_account = t1_fund_inf.fund_account
    and fund_inf.base_money_account_id = t1_fund_inf.base_money_account_id
    and fund_inf.money_type = t1_fund_inf.money_type
  left join(
    select
      money_type
      ,stock_account
      ,client_id
      ,account_owner_id
      ,sum(total_sell_amount + total_sell_fee - total_buy_fee - total_buy_amount) as trading_amount
      ,sum(case when position_status = 1 and stock_type <> 8192  then market_value else 0 end) as long_market_value
      ,sum(case when position_status = 2 and stock_type <> 8192  then market_value else 0 end) as short_market_value
      ,sum(case when position_status = 1 and stock_type =  8192  then market_value else 0 end)  as long_option_value
      ,sum(case when position_status = 2 and stock_type =  8192  then market_value else 0 end) as short_option_value
      ,sum(case when position_status = 1 and stock_type not in (8192,256) then market_value else 0 end) as long_stock_value
      ,sum(case when position_status = 2 and stock_type not in (8192,256) then market_value else 0 end) as short_stock_value
      ,sum(case when position_status = 1 and stock_type = 256  then market_value else 0 end) as long_wrnt_value
      ,sum(market_value) as market_value      
      ,sum(margin_init_amount) as margin_init_amount
      ,sum(margin_keep_amount) as margin_keep_amount
      ,sum(corp_action_value) as corp_action_value
      ,sum(corp_action_init_margin) as corp_action_init_margin
      ,sum(corp_action_mainten_margin) as corp_action_mainten_margin
      ,sum(case when position_status = 2 then  margin_keep_amount else 0 end ) as short_margin_keep_amount
      ,sum(case when position_status = 2 and stock_type not in (8192) then  margin_keep_amount else 0 end ) as short_stock_margin_keep_amount
      ,sum(case when position_status = 1 and stock_type not in (8192) then  margin_keep_amount else 0 end ) as long_stock_margin_keep_amount
      ,sum(case when position_status = 1 and stock_type =  8192 then margin_keep_amount else 0 end ) as                long_option_margin_keep_amount
      ,sum(case when position_status = 2 and stock_type =  8192 then margin_keep_amount else 0 end ) as                short_option_margin_keep_amount
      ,sum(inflated_share) as inflated_share
    from (
      select 
        money_type
        ,stock_account
        ,stock_code
        ,client_id
        ,exchange_type
        ,account_owner_id
        ,total_sell_amount
        ,total_sell_fee
        ,total_buy_fee
        ,total_buy_amount
        ,position_status
        ,stock_type
        ,market_value
        ,margin_init_amount
        ,margin_keep_amount
        ,inflated_share
        ,corp_action_value
        ,corp_action_init_margin
        ,corp_action_mainten_margin
      from 
        sahm_dws.dws_sas_ast_client_stock_inf_di
      where 
        ds = '{ds}'
    ) client_stock
    left join(
      select 
        stock_code
        ,exchange_type
        ,suspend_days
      from
        sahm_dim.dim_sa_pub_stock_basic_inf_df
      where 
        ds = '{ds}'
    ) stock_basic
    on
      client_stock.stock_code = stock_basic.stock_code
      and client_stock.exchange_type = stock_basic.exchange_type
    group by
      money_type
      ,stock_account
      ,client_id
      ,account_owner_id
  ) stock_inf
  on 
    fund_inf.client_id = stock_inf.client_id
    and fund_inf.account_owner_id = stock_inf.account_owner_id
    and fund_inf.fund_account = stock_inf.stock_account
    and fund_inf.money_type = stock_inf.money_type
  left join(
    select 
      sum(dividend_money)  as dividend_money
      ,account_asset_id
      ,fee_currency
      ,client_id
      ,account_owner_id
    from 
      sahm_dwd.dwd_sas_ast_customer_equity_di   
    where 
      equity_type in (17,21)
      and ds = '{ds}' 
      and status > 3 
      and status != 6 
      and((freeze_state = 1 and freeze_date <= '{strDs}') or (freeze_state=0 and freeze_date<= '{strDs}' and modify_date > '{strDs}'))
    group by 
      account_asset_id
      ,fee_currency
      ,client_id
      ,account_owner_id
  ) customer_equity
  on
    fund_inf.client_id = customer_equity.client_id
    and fund_inf.account_owner_id = customer_equity.account_owner_id
    and fund_inf.fund_account = substr(customer_equity.account_asset_id,2)
    and fund_inf.money_type = customer_equity.fee_currency
  left join (
    select 
      account_owner_id
      ,asset_account_id
      ,trade_date
      ,balance_log_date
      ,case when money_type = 4 then 'USD' else 'SAR' end as money_type
      ,client_id
      ,fund_account
      ,currency
      ,current_risk_ratio      --           当前风险比例              
      ,current_margin_call     --           当前活期保证金             
      ,current_debt_amount     --           当前债务金额              
      ,current_nav             --           当前NAV               
      ,current_im              --           当前IM                
      ,current_mm              --           当前MM                
      ,after_risk_status       --           预期风险状态              
      ,after_risk_ratio        --           预期风险比例              
      ,after_margin_call       --           预期活期保证金             
      ,after_debt_amount       --           预期债务金额              
      ,after_nav               --           预期NAV               
      ,after_im                --           预期IM                
      ,after_mm                --           预期MM                
    FROM
      sahm_dwd.dwd_sas_trd_option_expire_risk_di
    WHERE
      ds = '{ds}'
      and trigger_type = 2
  ) option_risk 
  on 
    fund_inf.client_id = option_risk.client_id
    and fund_inf.account_owner_id = option_risk.account_owner_id
    and fund_inf.fund_account = option_risk.fund_account
    and fund_inf.money_type = option_risk.money_type
  left join(
    select 
      exchange_type
      ,stock_account
      ,client_id
      ,money_type
      ,sum(case when exposure is not null and exposure != '-' then cast(exposure as decimal(32,9)) else 0 end) as exposure
    from 
      sahm_ads.ads_sa_bss_report_stock_margin_control_di
    where 
      ds = '{ds}'
    group by 
      exchange_type
      ,stock_account
      ,client_id
      ,money_type
  ) stock_margin
  ON
    fund_inf.fund_account = stock_margin.stock_account
    and fund_inf.money_type = stock_margin.money_type
    and fund_inf.client_id = stock_margin.client_id
  left join (
    select 
      case when id = 200015 then 'USD' when id = 200102 then 'SAR' else 'USD' end as money_type
      ,valve_value as value_call
    FROM
      sahm_dwd.dwd_sas_agt_control_valve_di
    where
      ds = '{ds}'
      and  (id = 200015 or id = 200102 )
  ) control_valve_call
  on 
    fund_inf.money_type = control_valve_call.money_type
  left join (
    select 
      case when id = 200017 then 'USD' when id = 200104 then 'SAR' else 'USD' end as money_type
      ,valve_value as value_close
    FROM
      sahm_dwd.dwd_sas_agt_control_valve_di
    where 
      ds = '{ds}'
      and (id = 200017  or id = 200104 )
  ) control_valve_close
  on 
    fund_inf.money_type = control_valve_close.money_type
) a
    """
    print(sql)
    spark.sql(sql)

    spark.sql(f"""
insert overwrite table {ads}.{t_target} partition(ds='{ds}')
select 
  init_date
  ,trade_date
  ,client_id
  ,fund_account
  ,money_type
  ,account_owner_id
  ,asset_account_id
  ,money_account_category
  ,mobile
  ,org_flag
  ,base_money_account_id
  ,english_name
  ,ae_code
  ,credit_limit
  ,trade_limit
  ,last_trade_date
  ,outstanding_bal
  ,market_value
  ,trading_amount
  ,long_market_value
  ,long_option_value
  ,short_market_value
  ,short_option_value
  ,short_stock_margin_keep_amount
  ,long_stock_margin_keep_amount
  ,long_option_margin_keep_amount
  ,short_option_margin_keep_amount
  ,exposure
  ,nav
  ,margin_init_amount
  ,margin_keep_amount
  ,margin_call
  ,margin_value
  ,risk_ratio
  ,mv
  ,days_of_outstanding_margin_call
  ,days_of_outstanding_call
  ,close_nature_days
  ,inflated_share
  ,forecasted_risk_ratio
  ,forecasted_loan
  ,forecasted_margin_call
  ,acc_int
  ,short_sell_int
  ,dividend_payable
  ,cash_shortfall
  ,total_reduced_im
  ,total_reduced_mm
  ,trade_date_t1
  ,credit_limit_t1
  ,trade_limit_t1
  ,last_trade_date_t1
  ,outstanding_bal_t1
  ,trading_amount_t1
  ,long_market_value_t1
  ,long_option_value_t1
  ,short_market_value_t1
  ,short_option_value_t1
  ,exposure_t1
  ,nav_t1
  ,margin_init_amount_t1
  ,margin_keep_amount_t1
  ,margin_call_t1
  ,margin_value_t1
  ,risk_ratio_t1
  ,mv_t1
  ,days_of_outstanding_margin_call_t1
  ,days_of_outstanding_call_t1
  ,close_nature_days_t1
  ,inflated_share_t1
  ,forecasted_risk_ratio_t1
  ,forecasted_loan_t1
  ,forecasted_margin_call_t1
  ,acc_int_t1
  ,short_sell_int_t1
  ,dividend_payable_t1
  ,cash_shortfall_t1
  ,total_reduced_im_t1
  ,total_reduced_mm_t1
  ,trade_date_t2
  ,credit_limit_t2
  ,trade_limit_t2
  ,last_trade_date_t2
  ,outstanding_bal_t2
  ,trading_amount_t2
  ,long_market_value_t2
  ,long_option_value_t2
  ,short_market_value_t2
  ,short_option_value_t2
  ,exposure_t2
  ,nav_t2
  ,margin_init_amount_t2
  ,margin_keep_amount_t2
  ,margin_call_t2
  ,margin_value_t2
  ,risk_ratio_t2
  ,mv_t2
  ,days_of_outstanding_margin_call_t2
  ,days_of_outstanding_call_t2
  ,close_nature_days_t2
  ,inflated_share_t2
  ,forecasted_risk_ratio_t2
  ,forecasted_loan_t2
  ,forecasted_margin_call_t2
  ,acc_int_t2
  ,short_sell_int_t2
  ,dividend_payable_t2
  ,cash_shortfall_t2
  ,total_reduced_im_t2
  ,total_reduced_mm_t2
  ,overdue_day
from 
  temp.{t_target}
where 
  ds = '{ds}'
          """)


def main():
    spark = SparkSession.builder.appName("ads_sa_bss_report_fund_margin_control_di").enableHiveSupport().getOrCreate()
    ####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'

    ds = str(sys.argv[1])

    ds1_dict_1 = spark.sql(
        f"""select trade_date from sahm_dim.dim_sa_pub_trade_date_df where trade_date<'{ds}' and sa_trade_status = 1 order by trade_date desc limit 1""").collect()[
        0].asDict()
    ds1 = ds1_dict_1["trade_date"]
    execute(ds1, spark)
    execute(ds, spark)
    spark.stop()


if __name__ == '__main__':
    main()
