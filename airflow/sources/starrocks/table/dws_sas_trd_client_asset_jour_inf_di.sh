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
SR_DB="${sr_db_dws}"
echo "SR_DB:${SR_DB}"

# 导入startrocks表名 不是redo表
SR_TBL="dws_sas_trd_client_asset_jour_inf_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="select trade_date ,member_id ,client_id ,account_owner_id ,fund_account ,hs_no ,money_type ,target_money_type ,business_type ,business_remark ,occur_time ,balance ,actual_balance ,other_fee ,quantity ,stock_code ,stock_name ,trade_price ,last_price ,remark ,created_time ,updated_time ,ds from sahm_dws.dws_sas_trd_client_asset_jour_inf_di where ds='${START_DATE}' "

# 执行前置SQL
PRE_SQL="truncate table ${SR_DB}.dws_sas_trd_client_asset_jour_inf_di"

#执行加载
streamLoad
