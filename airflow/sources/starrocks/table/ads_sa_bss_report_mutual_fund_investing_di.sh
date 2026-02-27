#!/bin/bash
# -*- coding: utf-8 -*-

source ${airflow_home}/template/starrocks/starrocks.sh

EXECUTION_DATE=$1
CLUSTER=$2

# startrocks库名
SR_DB="sahm_ads"
# startrocks表名
SR_TBL="ads_sa_bss_report_mutual_fund_investing_di"

# hive库名
HIVE_DB="sahm_ads"
# hive表名
HIVE_TBL="ads_sa_bss_report_mutual_fund_investing_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
select
init_date
,account_owner_id
,sahm_id
,client_name
,murabaha_asset_account
,inverstor_id
,csd_account
,contract_type
,murabaha_contract_no
,funds_margin_source
,margin_status
,margin_start_date
,contract_date
,margin_end_date
,interest
,currency
,facility_limit_amount
,profit_interest_fee
,account_opening_date
,transaction_reference
,d_w
,transaction_type
,transaction_date
,total_amount_paid
,narrative
,input_person
,bank_name
,bank_account
,order_col
,money_account_balance_log_id
,created_time
,created_by
from ${HIVE_DB}.${HIVE_TBL}
where ds = '${EXECUTION_DATE}'
and account_owner_id is not null
and sahm_id is not null
"

# 执行前置SQL
PRE_SQL="truncate table ${SR_DB}.${SR_TBL}"

#执行加载
streamLoad
