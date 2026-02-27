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
SR_TBL="ads_sa_pfk_account_info"
echo "SR_TBL:${SR_TBL}"
# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="SELECT member_id,hs_no,client_id,account_owner_id,approximate_annual_income,approximate_net_worth,source_of_income,investment_objective,employment_status,position_title,id_no_end_date,opened_date,birth_date,created_time,updated_time FROM sahm_ads.ads_sa_pfk_account_info ;"
echo "QUERY_SQL:${QUERY_SQL}"
# 执行前置SQL
PRE_SQL="TRUNCATE TABLE sahm_ads.ads_sa_pfk_account_info;"
echo "PRE_SQL:${PRE_SQL}"

#执行加载
streamLoad
