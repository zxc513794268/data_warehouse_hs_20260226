#!/bin/bash
# -*- coding: utf-8 -*-

source ${airflow_home}/template/starrocks/starrocks.sh

START_DATE="$1"
CLUSTER="$2"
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
SR_TBL="ads_sa_bss_report_margin_contract_fee_di"
echo "SR_TBL:${SR_TBL}"
# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="SELECT margin_start_date,margin_rescind_date,account_owner_id,fund_account,mura_type,client_name,margin_type,margin_contract_id,margin_status,pay_type,margin_end_date,money_type,mura_original_stock_code,stock_name,stock_quantity,trade_amount,principal_amount,fee_amount,vat_fee_amount,mura_management_fee,mura_management_fee_vat,mura_profit_interest_fee,mura_profit_interest_fee_vat,created_time,ds FROM sahm_ads.ads_sa_bss_report_margin_contract_fee_di WHERE ds = '${START_DATE}';"
echo "QUERY_SQL:${QUERY_SQL}"
# 执行前置SQL
PRE_SQL="truncate table  sahm_ads.ads_sa_bss_report_margin_contract_fee_di;"
echo "PRE_SQL:${PRE_SQL}"

#执行加载
streamLoad
