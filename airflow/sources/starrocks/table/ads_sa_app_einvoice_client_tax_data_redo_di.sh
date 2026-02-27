#!/bin/bash
# -*- coding: utf-8 -*-

START_DATE="$1"
CLUSTER="$2"
END_DATE="$3"
echo "START_DATE:${START_DATE} CLUSTER:${CLUSTER} END_DATE:${END_DATE}"
# END_DATE为空时，使用START_DATE
if [ -z "${END_DATE}" ]; then
    END_DATE=${START_DATE}
fi

source ${airflow_home}/template/starrocks/starrocks.sh
DT=${START_DATE}
get_last_trade_date
START_TRADE_DATE=${last_trade_date}

DT=${END_DATE}
get_last_trade_date
END_TRADE_DATE=${last_trade_date}

echo "${START_DATE}上一个交易日：${START_TRADE_DATE}"
echo "${END_DATE}上一个交易日：${END_TRADE_DATE}"

# 导入startrocks库名 feature_sahm_ads 、sahm_ads
SR_DB="${sr_db_ads}"
echo "SR_DB:${SR_DB}"

# 导入startrocks表名 不是redo表
SR_TBL="ads_sa_app_einvoice_client_tax_data_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="select invoice_date,product_type,account_owner_id,invoice_id,correct_flag,product_type_cn,fund_account,asset_account_code,client_id,stock_code,stock_name,product_name,product_name_sa,stock_id,money_type,exchange_type,trade_platform,invoice_type,invoice_serial_number,wechat_code,seller_info,vcfc_name,vcfc_address,seller_vat_number,seller_vat_cr,seller_mobile,seller_email,buyer_info,buyer_name,buyer_name_en,buyer_address,buyer_vat_cr,buyer_vat_number,buyer_id_no,buyer_hs_no,buyer_mobile,buyer_email,saudi_unit_price_sum,record_count,saudi_unit_price_sum_total,vat_rate,saudi_unit_price_sum_total_vat,saudi_unit_sum_total_and_sum_total_vat,all_saudi_unit_price_sum_total,all_saudi_unit_price_sum_total_vat,all_sum_total_and_all_sum_total_vat,load_data_time FROM sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di where ds>='${START_TRADE_DATE}' and ds<='${END_TRADE_DATE}' and saudi_unit_price_sum_total_vat>0;"

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.ads_sa_app_einvoice_client_tax_data_di where invoice_date >='${START_TRADE_DATE}' and  invoice_date <='${END_TRADE_DATE}'"

#执行加载
streamLoad
