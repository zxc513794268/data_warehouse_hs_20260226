#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_sa_data_promotion_fluctuation_feishu_di.sh
# 程序版本    : V1.00
# 功能描述    : 沙特核心指标飞书播报
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    :
# @Time      : 20250109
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
hive_table="ads_sa_data_promotion_fluctuation_feishu_di"
is_repair_partition=0

#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
group_names="group_promotion_fluctuation#group_common"
source ${airflow_home}/template/spark/spark.sh

get_mysql_conf(){
    # 获取集群连接信息
  CONNECT_NAME='airflow_conf_rw'
  db_uri=`awk -F '='  -v OFS='=' '/\['$CONNECT_NAME'\]/{a=1}a==1&&$1~/db_uri/{$1="";print $0;exit}' ${db_conf_file} | sed 's/^.//'`
  echo "db_uri:${db_uri}"
  mysql_host=$(echo $db_uri | awk -F[/:] '{print $5}')
  mysql_port=$(echo $db_uri | awk -F[/:] '{print $6}')
  mysql_db=$(echo $db_uri | awk -F/ '{print $4}' | awk -F? '{print $1}')
  mysql_user=`awk -F '=' '/\['$CONNECT_NAME'\]/{a=1}a==1&&$1~/username/{print $2;exit}' ${db_conf_file}`
  mysql_password=`awk -F '=' '/\['$CONNECT_NAME'\]/{a=1}a==1&&$1~/password/{print $2;exit}' ${db_conf_file}`
  args="execution_date=${EXECUTION_DATE},sr_host=${sr_host},sr_port=${sr_port},sr_user=${sr_user},sr_password=${sr_password},mysql_host=${mysql_host},mysql_port=${mysql_port},mysql_db=${mysql_db},mysql_user=${mysql_user},mysql_password=${mysql_password},group_names=${group_names}"
   echo "获取到mysql、sr连接信息:${args}"
}


#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"

get_mysql_conf
sparkJob
#monitorJob
