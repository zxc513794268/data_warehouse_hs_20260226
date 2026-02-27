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
SR_DB="$sr_db_ads"
echo "SR_DB:${SR_DB}"

# 导入startrocks表名
SR_TBL="ads_sa_user_profile_user_base_information_df"
echo "SR_TBL:${SR_TBL}"
# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="SELECT member_id,hs_no,gender,age,marital_status,education_level,employment,position,industry,annual_income,place_of_birth,country,province,city,signup_initial_channel_id,signup_initial_channel_name,signup_attribution_channel_id,signup_attribution_channel_name,signup_attribution_channel_department,signup_attribution_channel_pid1_name,signup_attribution_channel_pid2_name,account_open_initial_channel_id,account_open_initial_channel_name,account_open_attribution_channel_id,account_open_attribution_channel_name,account_open_attribution_channel_department,account_open_attribution_channel_pid1_name,account_open_attribution_channel_pid2_name,sa_account_open_initial_channel_id,sa_account_open_initial_channel_name,sa_account_open_attribution_channel_id,sa_account_open_attribution_channel_name,sa_account_open_attribution_channel_department,sa_account_open_attribution_channel_pid1_name,sa_account_open_attribution_channel_pid2_name,us_account_open_initial_channel_id,us_account_open_initial_channel_name,us_account_open_attribution_channel_id,us_account_open_attribution_channel_name,us_account_open_attribution_channel_department,us_account_open_attribution_channel_pid1_name,us_account_open_attribution_channel_pid2_name,deposit_attribution_channel_id,deposit_attribution_channel_name,deposit_attribution_channel_department,deposit_attribution_channel_pid1_name,deposit_attribution_channel_pid2_name,nationality,net_worth,source_of_income,fund_source_country,invest_knowledge_experience,appetite_for_risk,invest_objective,invest_period_years,loan_ratio,securities_invest_exp_years,margin_transaction_times,has_professional_certificate,has_traded_oversea_securities,has_shares_trading_exp,has_bonds_trading_exp,has_funds_trading_exp,has_fx_derivatives_exp,created_time,updated_time FROM sahm_ads.ads_sa_user_profile_user_base_information_df ;"
echo "QUERY_SQL:${QUERY_SQL}"
# 执行前置SQL
PRE_SQL="TRUNCATE TABLE sahm_ads.ads_sa_user_profile_user_base_information_df;"
echo "PRE_SQL:${PRE_SQL}"

#执行加载
streamLoad
