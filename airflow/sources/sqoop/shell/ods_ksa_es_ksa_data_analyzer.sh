#!/bin/sh
# -*- coding: utf-8 -*-
EXECUTION_DATE="$1"
start_date="$1"
CLUSTER="$2"
sync_type="$3" # init/inc
end_date="$4"
echo "sync_type:${sync_type}"
# 如果初始化
if [[ $sync_type == "init" ]];then
  # 今天
  end_date="$(date '+%Y-%m-%d')"
  # 一年前日期
  start_date="$(date -d "1 year ago" +%Y-%m-%d)"
fi
# end_date为空
if [[ $end_date == "" ]];then
  end_date="${start_date}"
fi
echo "start_date:${start_date}"
echo "end_date:${end_date}"
end_date_next=$(date -d "$end_date + 1 day" +%Y-%m-%d)
echo "end_date_next:${end_date_next}"
if [[ $start_date == "" || $end_date == "" ]];then
  echo "日期不能为空"
  exit  1
  else
    echo "start_date:${start_date},end_date:${end_date}"
fi
source ${airflow_home}/template/datax/datax.sh
current_date="$start_date"
accessId="${hq_accessId}"
accessKey="${hq_accessKey}"
endpoint="${hq_endpoint}"
echo "accessId:${accessId},accessKey:${accessKey},endpoint:${endpoint}"
table_name="ods_ksa_es_ksa_data_analyzer"
while [[ "$current_date" < "$end_date_next" ]]; do
  echo "current_date:${current_date}"
  es_index="${hq_es_index}-${current_date//-/.}"
  hdfs_path="${hdfs_base_dir}/sahm_ods.db/ods_ksa_es_ksa_data_analyzer/ds=${current_date}"
  hdfs_file_name="ods_ksa_es_ksa_data_analyzer_${current_date}"
  ds="${current_date}"
  hive_table_abs="sahm_ods.ods_ksa_es_ksa_data_analyzer"
  # 读取es_job_feature.json文件内容并替换变量
  job_content="$(< ${datax_job_dir}/${table_name}.json)"
  echo "variable.sh配置的defaultFS:${defaultFS}"
  job_content="${job_content//\{defaultFS\}/${defaultFS}}"
  job_content="${job_content//\{accessId\}/${accessId}}"
  job_content="${job_content//\{accessKey\}/${accessKey}}"
  job_content="${job_content//\{endpoint\}/${endpoint}}"
  job_content="${job_content//\{index\}/${es_index}}"
  job_content="${job_content//\{hdfs_path\}/${hdfs_path}}"
  job_content="${job_content//\{hdfs_file_name\}/${hdfs_file_name}}"
  job_content="${job_content//\{ds\}/${ds}}"
  job_name="${table_name}"
  # 启动datax任务 重新source
  source ${airflow_home}/template/datax/datax.sh
  dataxJob
  current_date=$(date -d "$current_date + 1 day" +%Y-%m-%d)
done


