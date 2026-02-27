#!/bin/bash
# -*- coding: utf-8 -*-

source ${airflow_home}/template/starrocks/starrocks.sh

START_DATE="$1"
CLUSTER="$2"
END_DATE="$3"
echo "原始输入：START_DATE:${START_DATE}"
echo "原始输入：CLUSTER:${CLUSTER}"
echo "原始输入：END_DATE:${END_DATE}"
# 参数校验
if [ -z "${START_DATE}" ]; then
    echo "请输入开始日期"
    exit 1
fi
if [ -z "${CLUSTER}" ]; then
    echo "请输入运行环境【feature、uat、prod】"
    exit 1
fi
# END_DATE为空时，使用START_DATE
if [ -z "${END_DATE}" ]; then
    END_DATE="${START_DATE}"
fi

# 开始、结束日期大小校验
start_date_timestamp=$(date -d "${START_DATE}" +%s)
end_date_timestamp=$(date -d "${END_DATE}" +%s)
if [ "${start_date_timestamp}" -gt "${end_date_timestamp}" ]; then
    echo "START_DATE 大于 END_DATE"
    exit 1
fi
echo "处理后 START_DATE:${START_DATE}"
echo "处理后 CLUSTER:${CLUSTER}"
echo "处理后 END_DATE:${END_DATE}"

# 导入startrocks库名 feature_sahm_ads 、sahm_ads
SR_DB="$sr_db_dws"
echo "SR_DB:${SR_DB}"

# 导入startrocks表名
SR_TBL="dws_sas_ast_client_stock_inf_di"
echo "SR_TBL:${SR_TBL}"
# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="SELECT init_date,stock_account,stock_code,exchange_type,money_type,member_id,client_id,deri_stock_code,stock_name_tc,stock_name_en,stock_name,current_quantity,delivery_quantity,correct_quantity,last_price,cost_price,stock_type,position_status,init_margin_ratio,short_interest_rate,keep_margin_ratio,margin_init_amount,margin_keep_amount,market_value,margin_value,hq_stock_code,suspens_date,holding_balance_share,need_settle_in_from_party,other_freeze_balance_share,law_freeze_balance_share,inflated_share,trade_platform,last_trade_date,stock_status,created_time,updated_time,from_source_id,account_owner_id,asset_account_id,trade_freeze_balance_share,today_trade_buy_share,today_trade_sell_share,balance_share_cost_price,status,verify_md5,flag_bit,features,create_time_utc,update_time_utc,total_sell_amount,total_buy_amount,total_sell_qty,total_buy_qty,version,break_even_price,total_sell_fee,total_buy_fee,break_even_price_from_settle,view_status_bit,short_total_buy_amount,short_total_sell_amount,short_total_sell_qty,short_total_buy_qty,short_total_sell_fee,short_total_buy_fee,settle_t1_share,settle_t2_share,trade_netting_share,plate,market_cap,margin_ratio,credit_ratio,fx_hk_rate,mortgage_value,init_margin_amount,current_share_after_clearing,custodian_id,keep_margin_amount,first_holding_date,last_holding_date,total_sell_amount_after_settle,total_buy_amount_after_settle,short_total_sell_amount_settle,short_total_buy_amount_settle,stock_type_en,margin_switch,product_type,is_va_etf,ds FROM sahm_dws.dws_sas_ast_client_stock_inf_di WHERE init_date >= '${START_DATE}' AND init_date <= '${END_DATE}';"
echo "QUERY_SQL:${QUERY_SQL}"
# 执行前置SQL
PRE_SQL="DELETE FROM sahm_dws.dws_sas_ast_client_stock_inf_di WHERE init_date >= '${START_DATE}' AND init_date <= '${END_DATE}';"
echo "PRE_SQL:${PRE_SQL}"

#执行加载
streamLoad
