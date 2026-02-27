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
SR_TBL="dws_sas_ast_client_fund_inf_di"
echo "SR_TBL:${SR_TBL}"
# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="SELECT init_date,client_id,fund_account,money_type,purchase_power_flag,current_balance,money_out_freeze_amount,law_freeze_asset_balance,other_freeze_asset_balance,money_out_today,money_in_today,penalty,short_penalty,inflated_amount,credit_limit,margin_limit,credit_limit_expiry_date,margin_limit_expiry_date,need_settle_in_from_party,money_holding_balance,cost_fee_today,interest_rate_id,settle_t1_amount,settle_t2_amount,trade_netting_amount,margin_call,margin_call_penalty,margin_call_unify,margin_call_penalty_unify,created_time,updated_time,balance_log_date,from_source_id,account_owner_id,verify_md5,flag_bit,clearing_current_balance,third_party_buy_power,base_money_account_id,margin_type,margin_contract_id,margin_trade_limit,margin_status,nav,nav_int,ds FROM sahm_dws.dws_sas_ast_client_fund_inf_di WHERE init_date >= '${START_DATE}' AND init_date <= '${END_DATE}';"
echo "QUERY_SQL:${QUERY_SQL}"
# 执行前置SQL
PRE_SQL="DELETE FROM sahm_dws.dws_sas_ast_client_fund_inf_di WHERE init_date >= '${START_DATE}' AND init_date <= '${END_DATE}';"
echo "PRE_SQL:${PRE_SQL}"

#执行加载
streamLoad
