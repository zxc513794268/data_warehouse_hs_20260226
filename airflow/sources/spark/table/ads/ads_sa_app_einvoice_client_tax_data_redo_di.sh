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

start_date=$1
EXECUTION_DATE=$1
CLUSTER="$2"
end_date="$3"
hive_db="sahm_ads"
hive_table="ads_sa_app_einvoice_client_tax_data_redo_di"

#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
args=${start_date}
kwargs=is_trans_trade_date=1
spark_conf="--conf spark.sql.autoBroadcastJoinThreshold=50971520"

echo "args:${args}"
echo "kwargs:${kwargs}"
source ${airflow_home}/template/spark/spark.sh

#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"

sparkJobSQL
#monitorJob
