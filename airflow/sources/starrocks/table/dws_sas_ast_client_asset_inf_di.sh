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
SR_DB="${sr_db_dws}"
echo "SR_DB:${SR_DB}"

# 导入startrocks表名
SR_TBL="dws_sas_ast_client_asset_inf_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="select init_date, member_id, client_id, fund_account, money_type, stock_balance, fund_balance, onload_balance, inflated_balance, freeze_balance, current_net_balance, bfo_net_balance, bfo_stock_balance, bfo_fund_balance, net_deposit_balance, net_transfer_balance, adjust_balance, day_profit, day_profit_ratio, field_1, created_by, updated_by, created_time, updated_time from sahm_dws.dws_sas_ast_client_asset_inf_di where ds>='${START_DATE}' and ds<='${END_DATE}' "

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.dws_sas_ast_client_asset_inf_di where init_date >= '${START_DATE}' AND init_date <= '${END_DATE}' "

#执行加载
streamLoad
