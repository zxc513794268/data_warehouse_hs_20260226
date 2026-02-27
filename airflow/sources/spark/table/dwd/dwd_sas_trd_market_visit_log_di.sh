#!/bin/sh


EXECUTION_DATE=$1
start_date=$1
CLUSTER="$2"
# 为保持风格一致，第三个参数$3 inc/init，在这没用
# 如果没传end_date,则默认为start_date
if [ "$4" == "" ]; then
    end_date=$1
else
    end_date=$4
fi
hive_db="sahm_dwd"
hive_table="dwd_sas_trd_market_visit_log_di"


#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
spark_conf="--conf spark.sql.session.timeZone=UTC"
args="${start_date} ${end_date}"
echo "args:${args}"
class_name="com.huasheng.VisitLog"

source ${airflow_home}/template/spark/spark.sh
sparkJob
#monitorJob
