#!/bin/bash
# -*- coding: utf-8 -*-

#source ${airflow_home}/conf/prod/variable.sh

START_DATE="$1"

CLUSTER="$2"
END_DATE="$3"
# END_DATE为空时，使用START_DATE
if [ -z "${END_DATE}" ]; then
    END_DATE=${START_DATE}
fi

source ${airflow_home}/template/starrocks/starrocks.sh

# 导入startrocks库名 feature_sahm_ads 、sahm_ads
SR_DB="${sr_db_ads}"
echo "SR_DB:${SR_DB}"

# 导入startrocks表名
SR_TBL="ads_bss_report_margin_load_balance_summary_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="select
 ds
,client_id
,fund_account
,english_name
,money_account_category
,money_account_status
,org_flag
,owner_status
,unadjust_load_balance_sar
,unadjust_load_balance_usd
,unadjust_load_balance_cny
,unadjust_load_balance_hkd
,credit_balance_sar
,credit_balance_usd
,credit_balance_cny
,credit_balance_hkd
,first_stock_name
,first_stock_code
,first_stock_value
,fisrt_value_of_total_per
,second_stock_name
,second_stock_code
,second_stock_value
,second_value_of_total_per
,third_stock_name
,third_stock_code
,third_stock_value
,third_value_of_total_per
,market_value_sar
,market_value_usd
,market_value_cny
,market_value_hkd
,usd_rate
,hkd_rate
,chn_rate
,load_data_time
,init_date
from sahm_ads.ads_sa_bss_report_margin_load_balance_summary_di where ds>='${START_DATE}' and ds<='${END_DATE}' "

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.ads_bss_report_margin_load_balance_summary_di where ds >= '${START_DATE}' AND ds <= '${END_DATE}' "

#执行加载
get_processed_presql_postsql
streamLoad
