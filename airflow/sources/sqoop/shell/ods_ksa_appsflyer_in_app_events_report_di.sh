#!/bin/sh


EXECUTION_DATE=$1
CLUSTER="$2"
sync_type="$3"
hive_db="sahm_ods"
hive_table="ods_ksa_appsflyer_in_app_events_report_di"


#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode="client"
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
args="${EXECUTION_DATE} ${CLUSTER} ${sync_type}"
echo "args:${args}"

source ${airflow_home}/template/spark/spark.sh
sparkJob
#monitorJob
