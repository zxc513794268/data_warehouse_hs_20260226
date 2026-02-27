#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_ma_user_profile_trade_attribute_di.sh
# 程序版本    : V1.00
# 功能描述    : 层入库调度脚本
# 参数描述    :
# 执行命令    ：sh ads_ma_user_profile_trade_attribute_di.sh 执行日期  运行环境
# Date        ：14/03/2023 15:03:34
# Author      : @aluka
# 变更日志    :
#**************************************************************************************************
source  ${airflow_home}/conf/variable.sh
source ${airflow_home}/template/spark/spark.sh

# EXECUTION_DATE  执行日期
# CLUSTER         运行环境  feature && uat && prod
# queue           提交队列 online/default
# deploy_mode
# driver_memory
# executor_memory
# executor_cores
# max_executors
# min_executors
# check_sql   规则检查SQL
# rule        规则条件

#===========================================================================================================
# 调度自定义参数

EXECUTION_DATE=$1
CLUSTER="$2"
class_name="com.hst.bigdata.application.EventViewCreateApplication"
spark_jar_file="${template_dir}/spark/userprofile/portrait-event-1.0-jar-with-dependencies.jar"
ddl_file_path="/home/airflow/airflow/sources/script/jar/portrait/ddl"


#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>

#queue="online"
deploy_mode="client"
#driver_memory="1g"
#executor_memory="4g"
#executor_cores="1"
#max_executors="3"
#min_executors="1"

args="--executionDate ${EXECUTION_DATE} --filePath ${ddl_file_path}  --isInit  0"


#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"



JavaJar
#monitorJob
