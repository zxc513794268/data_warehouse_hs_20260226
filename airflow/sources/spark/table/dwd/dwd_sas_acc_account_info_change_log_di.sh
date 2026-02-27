#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Name        : dwd_sas_acc_account_info_change_log_di.sh
# Version     : V1.00
# Date        ： 2023-04-04 17:10:57.874955
# Author      : @Aluka
# Description : DWD层入库调度脚本
# command     : sh dwd_sas_acc_account_info_change_log_di.sh 执行日期  运行环境
# Parameter   :
# Dependence  : ods_ksa_broker_account_info_change_log_di
# Logs        :
#           2023-04-04 17:10:57.874955  @system   初始化生成调度脚本
# 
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


EXECUTION_DATE=$1
CLUSTER="$2"
hive_db="sahm_dwd"
hive_table="dwd_sas_acc_account_info_change_log_di"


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






sparkJob
#monitorJob