#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ods_ksa_es_ksa_data_analyzer.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    :
# @Time      : 2023-05-11
# 变更日志    :
#**************************************************************************************************

# EXECUTION_DATE  执行日期
# CLUSTER         运行环境  feature && feature && prod
# queue           提交队列 oneline/default
# deploy_mode
# driver_memory
# executor_memory
# executor_cores
# max_executors
# min_executors
# check_sql   规则检查SQL
# rule        规则条件

START_DATE=$1
CLUSTER="$2"
END_DATE="$3"
if [ -z "${END_DATE}" ]; then
    END_DATE=${START_DATE}
fi

#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""


source ${airflow_home}/template/starrocks/starrocks.sh
DT=${START_DATE}
get_last_trade_date
START_TRADE_DATE=${last_trade_date}

echo "${START_DATE}上一个交易日：${START_TRADE_DATE}"


SR_DB="${sr_db_ads}"
echo "SR_DB:${SR_DB}"

sr_sql="INSERT INTO ads_sa_app_einvoice_client_tax_data_redo_finish_di(invoice_date, account_cnt) SELECT invoice_date, COUNT(DISTINCT account_owner_id) AS account_cnt FROM ads_sa_app_einvoice_client_tax_data_di WHERE     invoice_date >= '${START_TRADE_DATE}'AND invoice_date <= '${END_DATE}'GROUP BY invoice_date"
echo "sr_sql:${sr_sql}"
#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"

executeSql "${sr_sql}"
#monitorJob
