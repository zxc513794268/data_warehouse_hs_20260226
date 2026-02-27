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

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="v_ads_sa_ast_client_asset_inf_di"

# 导入startrocks库名 feature_sahm_ads 、sahm_ads
SR_DB="${sr_db_ads}"
echo "SR_DB:${SR_DB}"

# 导入startrocks表名
SR_TBL="ads_sa_ast_client_asset_inf_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="""
SELECT  init_date
       ,member_id
       ,client_id
       ,fund_account
       ,money_type
       ,stock_balance
       ,fund_balance
       ,onload_balance
       ,inflated_balance
       ,freeze_balance
       ,current_net_balance
       ,bfo_net_balance
       ,bfo_stock_balance
       ,bfo_fund_balance
       ,net_deposit_balance
       ,net_transfer_balance
       ,adjust_balance
       ,day_profit
       ,day_profit_ratio
       ,field_1
       ,created_by
       ,updated_by
       ,created_time
       ,updated_time
       ,sar_rate
       ,usd_rate
FROM ${HIVE_DB}.${HIVE_TBL}
WHERE ds >= '${START_DATE}'
AND ds <= '${END_DATE}'
AND member_id is not null
AND client_id is not null
AND fund_account is not null
AND money_type is not null
and current_net_balance <> 0;
"""

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.${SR_TBL} where init_date >= '${START_DATE}' AND init_date <= '${END_DATE}'"

# 插入任务完成标识
AFT_SQL="insert into sahm_ads.ads_task_finish_result_df(init_date, task_name, finish_status) values('${END_DATE}', 'asset_update', 1)"

#执行加载
streamLoad

# 执行AFT_SQL
executeSql "${AFT_SQL}"
