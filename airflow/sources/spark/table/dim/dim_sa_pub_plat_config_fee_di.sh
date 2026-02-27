#!/bin/sh
# -*- coding: utf-8 -*-
# author: ouyanglouzhu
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
hive_db="sahm_dim"
hive_table="dim_sa_pub_plat_config_fee_di"

#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
args=${EXECUTION_DATE}

source ${airflow_home}/template/spark/spark.sh

#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"

sparkJobSQL
#monitorJob
