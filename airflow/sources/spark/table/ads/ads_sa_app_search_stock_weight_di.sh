#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_sa_app_search_stock_weight_di.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# 依赖表      : sahm_ods.ods_ksa_sensors_event_data_di
# @Author    :  hongyu.zhang
# @Time      : 2023-08-24 12:02:41.537353
# 变更日志    :  
#**************************************************************************************************
EXECUTION_DATE=$1
CLUSTER="$2"
sync_type="$3"
hive_db="sahm_ads"
hive_table="ads_sa_app_search_stock_weight_di"
#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory="4g"
executor_memory="6g"
executor_cores="4"
max_executors="8"
min_executors=""
class_name=com.fintools.algo.stock.search.SearchWeight

source ${airflow_home}/template/spark/spark.sh
init_params
args="ds=${EXECUTION_DATE} days=60 environment=${CLUSTER} tableName=sahm_ads.ads_sa_app_search_stock_weight_di"
# EXECUTION_DATE  执行日期
# CLUSTER         运行环境  feature && uat && prod
# queue           提交队列 oneline/default
# deploy_mode      
# driver_memory      
# executor_memory         
# executor_cores       
# max_executors 
# min_executors
# check_sql   规则检查SQL
# rule        规则条件

#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"

checkS3PathJob
# 执行sparkJob或者sparkSQL
sparkJob