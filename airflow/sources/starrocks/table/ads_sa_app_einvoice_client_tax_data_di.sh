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
SR_TBL="ads_sa_app_einvoice_client_tax_data_di"
echo "SR_TBL:${SR_TBL}"
# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="SELECT invoice_date,product_type,account_owner_id,invoice_id,correct_flag,product_type_cn,fund_account,asset_account_code,client_id,stock_code,stock_name,product_name,product_name_sa,stock_id,money_type,exchange_type,trade_platform,invoice_type,invoice_serial_number,wechat_code,seller_info,vcfc_name,vcfc_address,seller_vat_number,seller_vat_cr,seller_mobile,seller_email,buyer_info,buyer_name,buyer_name_en,buyer_address,buyer_vat_cr,buyer_vat_number,buyer_id_no,buyer_hs_no,buyer_mobile,buyer_email,saudi_unit_price_sum,record_count,saudi_unit_price_sum_total,vat_rate,saudi_unit_price_sum_total_vat,saudi_unit_sum_total_and_sum_total_vat,all_saudi_unit_price_sum_total,all_saudi_unit_price_sum_total_vat,all_sum_total_and_all_sum_total_vat,load_data_time FROM sahm_ads.ads_sa_app_einvoice_client_tax_data_di WHERE ds >= '${START_DATE}' AND ds <= '${END_DATE}' and saudi_unit_price_sum_total_vat>0;"
echo "QUERY_SQL:${QUERY_SQL}"
# 执行前置SQL
PRE_SQL="DELETE FROM sahm_ads.ads_sa_app_einvoice_client_tax_data_di WHERE invoice_date >= '${START_DATE}' AND invoice_date <= '${END_DATE}';"
echo "PRE_SQL:${PRE_SQL}"

#执行加载
streamLoad
