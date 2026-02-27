#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : dwd_sas_trd_sensors_event_all_column_di.sh
# 程序版本    : V1.00
# 功能描述    : 层入库调度脚本
# 参数描述    :
# 执行命令    ：sh dwd_sas_trd_sensors_event_all_column_di.sh 执行日期  运行环境
# Date        ：2024-06-13
# Author      : @byron.wu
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
hive_db="sahm_dwd"
hive_table="dwd_sas_trd_sensors_event_all_column_di"
class_name="com.hst.bigdata.application.EventJsonLoadApplication"
source  ${airflow_home}/conf/variable.sh
jar_file_path="${cloud_template_dir}/spark/userprofile/portrait-event-1.0-jar-with-dependencies.jar"

source_file_path="${data_path}/sahm_ods/ods_ksa_sensors_event_data_di"


#=============================================================================================================
# --driver-java-options "-Xss4m"
# --conf "spark.executor.extraJavaOptions=-Xss4m -XX:NewRatio=3 -XX:+UseParallelGC -XX:MetaspaceSize=256m -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=1g -XX:-UseBiasedLocking"
#spark资源调度参数配置<为空为默认参数配置>
#queue=""
#deploy_mode=""
driver_memory="6g"
executor_memory="8g"
executor_cores="3"
max_executors=""
min_executors=""


spark_conf="--driver-java-options \"-Xss4m\"  --conf \"spark.executor.extraJavaOptions=-Xss4m -XX:NewRatio=3 -XX:+UseParallelGC -XX:MetaspaceSize=256m -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=1g -XX:-UseBiasedLocking \" "

args=" --executionDate ${EXECUTION_DATE}  --hiveTableName  ${hive_db}.${hive_table} --sourceFilePath ${source_file_path}"
source ${airflow_home}/template/spark/spark.sh
#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"

sparkJob
#monitorJob
