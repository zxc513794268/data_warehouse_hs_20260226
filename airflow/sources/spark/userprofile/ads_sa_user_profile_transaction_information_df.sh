#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_sa_user_profile_transaction_information_df.sh
# 程序版本    : V1.00
# 功能描述    : 层入库调度脚本
# 参数描述    :
# 执行命令    ：sh ads_sa_user_profile_transaction_information_df.sh 执行日期  运行环境
# Date        ：14/03/2023 15:03:34
# Author      : @aluka
# 变更日志    :
#**************************************************************************************************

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
hive_db="sahm_ads"
hive_table="ads_sa_user_profile_transaction_information_df"
class_name="com.hst.LoadPortraitTag"
source  ${airflow_home}/conf/variable.sh
jar_file_path="${cloud_template_dir}/spark/userprofile/user_personas-1.0-SNAPSHOT-jar-with-dependencies.jar"

#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode="client"
driver_memory=""
executor_memory=""
executor_cores="4"
max_executors="10"
min_executors=""

args="${EXECUTION_DATE}  ${hive_db}  ${hive_table}"
source ${airflow_home}/template/spark/spark.sh

#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"


sparkJob
#monitorJob
