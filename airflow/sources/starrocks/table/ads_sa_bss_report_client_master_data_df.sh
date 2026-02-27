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
SR_TBL="ads_sa_bss_report_client_master_data_df"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
select
account_opening_date
,concat(client_id, '-',fund_account) as client_code
,client_id
,fund_account
,sahm_id
,fund_account_type
,product
,id
,id_type
,id_expiry_date
,csd_account_number
,name_arabic
,eng_name
,account_status
,fund_account_status
,date_of_birth
,investor_type
,nationality
,gender
,init_risk
,finally_risk
,source_of_income
,opened_electronically_and_offline
,trade_limit_flag
,fee_code
,fee_effective_date
,investment_objective
,created_by
,updated_by
,created_time
,updated_time
from sahm_ads.ads_sa_bss_report_client_master_data_df
where account_opening_date is not null
and client_id is not null
and fund_account is not null
"

# 执行前置SQL
PRE_SQL="truncate table sahm_ads.ads_sa_bss_report_client_master_data_df"

# 去掉数据量对比
isNumCheck=0

#执行加载
streamLoad
