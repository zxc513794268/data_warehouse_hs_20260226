#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : dws_sas_ast_client_stock_inf_di.sh
# 程序版本    : V1.00
# 功能描述    : sahm_dws层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    :  
# @Time      : 2023-04-14 12:04:35.447415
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

source ${airflow_home}/template/spark/spark.sh
source ${airflow_home}/template/spark/date_utils.sh

EXECUTION_DATE=$1
CLUSTER="$2"
hive_db="sahm_dws"
hive_table="dws_sas_ast_client_stock_inf_di"

#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
#=============================================================================================================
#特殊参数处理
get_last_biz_date
get_last_us_trade_date
kwargs="exec_date=${EXECUTION_DATE},last_biz_date=${last_biz_date},last_us_trade_date=${last_us_trade_date}"
#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"

sparkJobSQL
#monitorJob