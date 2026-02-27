#!/bin/bash
# -*- coding: utf-8 -*-

#source ${airflow_home}/conf/prod/variable.sh

START_DATE="$1"

CLUSTER="$2"
# END_DATE为空时，使用START_DATE
if [ -z "${END_DATE}" ]; then
    END_DATE=${START_DATE}
fi

source ${airflow_home}/template/starrocks/starrocks.sh

# 导入startrocks库名 feature_sahm_ads 、sahm_ads
SR_DB="sahm_ads"
echo "SR_DB:${SR_DB}"

# 导入startrocks表名
SR_TBL="ads_app_search_stock_weight_df"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="select security_code,data_type,search_weight from sahm_ads.ads_sa_app_search_stock_weight_di where ds='${START_DATE}' "

# 执行前置SQL
PRE_SQL="truncate table  sahm_ads.ads_app_search_stock_weight_df"
isNumCheck=0
#执行加载
streamLoad
