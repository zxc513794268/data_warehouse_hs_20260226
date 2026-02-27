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
SR_TBL="ads_bss_report_hq_half_hour_volume_sa_di"
echo "SR_TBL:${SR_TBL}"
# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="SELECT kline_date,kline_time,stock_code,market,volume,volume_pre,volume_mid,volume_post,turnover,turnover_pre,turnover_mid,turnover_post FROM sahm_ads.ads_bss_report_hq_half_hour_volume_sa_di WHERE kline_date >= '${START_DATE}' AND kline_date <= '${END_DATE}';"
echo "QUERY_SQL:${QUERY_SQL}"
# 执行前置SQL
PRE_SQL="DELETE FROM sahm_ads.ads_bss_report_hq_half_hour_volume_sa_di WHERE kline_date >= '${START_DATE}' AND kline_date <= '${END_DATE}';"
echo "PRE_SQL:${PRE_SQL}"

#执行加载
get_processed_presql_postsql
streamLoad
