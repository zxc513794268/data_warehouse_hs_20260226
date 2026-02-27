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

# 导入startrocks库名 feature_sahm_ads 、sahm_ads
SR_DB="${sr_db_ads}"
echo "SR_DB:${SR_DB}"

# 导入startrocks表名 不是redo表
SR_TBL="ads_sa_crm_client_asset_jour_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
select
  member_id,
  trade_date,
  business_type,
  actual_balance_usd,
  actual_balance_sar,
  created_time,
  updated_time
from sahm_ads.ads_sa_crm_client_asset_jour_di
where ds='${START_DATE}'
"

# 执行前置SQL
PRE_SQL="truncate table sahm_ads.ads_sa_crm_client_asset_jour_di"

#执行加载
streamLoad
