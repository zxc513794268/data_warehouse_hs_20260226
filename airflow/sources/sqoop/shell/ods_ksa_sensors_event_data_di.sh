#！ bin/bash



function get_json() {

  echo "${1//\"/}" | sed "s/.*$2:\([^,}]*\).*/\1/"

}
function printMassage() {

  echo "==============================================$1=============================================="

}


if [ $# -ne 2 ]; then

  printMassage "请传入正确的参数"

  exit 1

fi



if [ x"$1" = x ]; then

  printMassage "请传入正确的日期参数"

  exit 1

fi



#加载变量

source ${airflow_home}/conf/variable.sh

#日期

execution_date=$1

env=$2

#sensors_token

token='4647ec16cbe8b957e6510ddae786674c56270fd036310c4b8301b30f696e2d26'

printMassage "判断当前环境"

if [ "$env" = "feature" ] || [ "$env" = "uat" ] ; then

  printMassage "当前环境为：$env "

  #测试环境 default

  project='default'

fi

if [ "$env" = "prod" ]; then

  printMassage "当前环境为：prod "

  #测试环境 default

  project='production'

fi

target_path=${cloud_batch_dir}/sahm_ods/ods_ksa_sensors_event_data_di/ds="${execution_date}"/


#生产环境

#target_path=oss://xxxxx/sahm_ods/ods_ksa_sensors_event_data_di/ds="${execution_date}"/
local_path=/home/${hadoop_user}/sensors_data

properties_path="${local_path}/scDownLoad.properties"
jar_file_path="oss://sahm-hs-onedata-prod/script/jar/dataDownLoad-1.0-SNAPSHOT.jar"
execution_sql="select * FROM events where date = '${execution_date}'"
FILE=${local_path}/event_${execution_date}.json

printMassage "获取${execution_date}日期应下载数据量"
#获取应下载数据量

all_count=$(curl "http://sensors-web.alsahm.com.sa/api/sql/query?token=${token}&project=${project}" \
  -X POST \
  --data-urlencode "q=select count(*) as num from (${execution_sql}) tmp /*MAX_QUERY_EXECUTION_TIME=1800*/" \
  --data-urlencode "format=json")



printMassage "跳转到hadoop->${hadoop_host}"

echo "ssh -i ${ssh_file_path} ${hadoop_user}@${hadoop_host} <<remotessh"

ssh -i ${ssh_file_path} ${hadoop_user}@${hadoop_host} <<remotessh

set -e



#判断路径是否存在

echo "==============================================判断目标路径是否存在=============================================="

if [ -d "/home/${hadoop_user}/sensors_data" ]; then

  echo "==============================================目标路径已经存在=============================================="

else

  echo "==============================================目标路径不存在，正在创建目录=============================================="

  mkdir /home/${hadoop_user}/sensors_data

  if [ $? -ne 0 ]; then

    echo "==============================================目标路径创建失败，程序结束=============================================="

    exit 1

  else

    echo "==============================================目标路径创建成功=============================================="

  fi



fi

echo "==============================================开始下载 --${execution_date}-- 事件数据=============================================="

if [ "$env" = "feature" ] || [ "$env" = "uat" ] ; then

  curl "http://sensors-web.alsahm.com.sa/api/sql/query?token=${token}&project=${project}" \
    -X POST \
    --data-urlencode "q=${execution_sql} /*MAX_QUERY_EXECUTION_TIME=1800*/" \
    --data-urlencode "format=json" \
    >${FILE}
fi
if [ "$env" = "prod" ]; then

echo "
  spark-submit \
  --master yarn \
  --deploy-mode client \
  --queue hive \
  --driver-memory  8g \
  --executor-memory 8g \
  --executor-cores 2   \
  --name scDataDownLoad \
  --conf spark.dynamicAllocation.enabled=true  \
  --conf spark.hadoop.hive.exec.max.dynamic.partitions=5000 \
  --conf spark.dynamicAllocation.maxExecutors=3 \
  --conf spark.sql.legacy.timeParserPolicy=CORRECTED    \
  --conf spark.dynamicAllocation.minExecutors=1 \
  --conf spark.executor.extraJavaOptions=-XX:+UseG1GC  \
  --class com.hst.bigdata.dbDataDownLoad ${jar_file_path} ${properties_path} '${local_path}' '${execution_sql}/*SA(${project})*/' ${execution_date}
"
  spark-submit \
  --master yarn \
  --deploy-mode client \
  --queue hive \
  --driver-memory  8g \
  --executor-memory 8g \
  --executor-cores 2   \
  --name scDataDownLoad \
  --conf spark.dynamicAllocation.enabled=true  \
  --conf spark.hadoop.hive.exec.max.dynamic.partitions=5000 \
  --conf spark.dynamicAllocation.maxExecutors=3 \
  --conf spark.sql.legacy.timeParserPolicy=CORRECTED    \
  --conf spark.dynamicAllocation.minExecutors=1 \
  --conf spark.executor.extraJavaOptions=-XX:+UseG1GC  \
  --class com.hst.bigdata.dbDataDownLoad ${jar_file_path} ${properties_path} "${local_path}" "${execution_sql}/*SA(${project})*/" ${execution_date}

fi

echo "==============================================--${execution_date}-- 事件数据下载完成=============================================="



remotessh

if [ "$env" = "feature" ] || [ "$env" = "uat" ] ; then

  num=$(get_json "${all_count}" "num")

  get_num=$(ssh -i ${ssh_file_path} ${hadoop_user}@${hadoop_host} "awk 'END{print NR}' ${FILE}")

  if [ $((${get_num}-${num})) -ge   0 ]; then

    echo "==============================================需求数据量：${num} =============================================="

    echo "==============================================下载数据量：${get_num}=============================================="

    echo "==============================================数据量对比成功=============================================="

  else

    echo "==============================================需求数据量：${num} =============================================="

    echo "==============================================下载数据量：${get_num}=============================================="

    echo "==============================================数据量对比不成功，程序结束=============================================="

    exit 1

  fi

#  if [ $((${get_num}-${num})) -ge 0 ]; then
#
#    printMassage "需求数据量：${num} "
#
#    printMassage "下载数据量：${get_num} "
#
#    printMassage "数据量对比成功"
#
#  else
#
#    printMassage "需求数据量：${num} "
#
#    printMassage "下载数据量：${get_num}"
#
#    printMassage "数据量对比不成功，程序结束"
#
#    exit 1
#
#  fi

fi





echo "==============================================导入数据中=============================================="


echo "ssh -i ${ssh_file_path} ${hadoop_user}@${hadoop_host} <<remotessh"
ssh -i ${ssh_file_path} ${hadoop_user}@${hadoop_host} <<remotessh
set -e
function printMassage() {

  echo "==============================================$1=============================================="

}
printMassage $env
if [ "$env" = "feature" ] || [ "$env" = "uat" ]; then

    #测试环境用

      printMassage "上传到s3中"



    echo "aws s3 cp ${FILE} ${target_path}"

    aws s3 cp ${FILE} ${target_path}
    wait

fi

if [ "$env" = "prod" ]; then
  if test -f "${FILE}"; then
    rm ${FILE}
    wait
  fi
  echo  "cat ${local_path}/${execution_date}_*.json > ${FILE}"

  cat ${local_path}/${execution_date}_* > ${FILE}
  wait
fi
remotessh

get_compact_num=$(ssh -i ${ssh_file_path} ${hadoop_user}@${hadoop_host} "awk 'END{print NR}' ${FILE}")
if [ ${get_compact_num} -gt 0 ]; then
      printMassage "小文件合并成功"
else
      printMassage "小文件合并不成功，程序结束"
      exit 1
fi

hive_command="alter table sahm_ods.ods_ksa_sensors_event_data_di add if not exists partition (ds = '$execution_date')"
echo "hive -e \"$hive_command\" 2>&1"
  execute_hive_command() {
      execute_hive_result=$(ssh -i ${ssh_file_path} ${hadoop_user}@${hadoop_host} "hive -e \"$hive_command\" 2>&1")
      # 检查命令是否执行成功
      if [[ $execute_hive_result == *"OK"* ]]; then
          return 0
      else
          echo "$execute_hive_result"
          return 1
      fi
  }
  # 循环执行 Hive 命令,直到成功
max_retries=20
retry_count=0
while [[ $retry_count -lt $max_retries ]]; do
    execute_hive_command

    # 如果命令执行成功,退出循环
    if [[ $? -eq 0 ]]; then
        echo "Partition addition successful"
        break
    else
        echo "Partition addition failed, retrying..."
        retry_count=$((retry_count + 1))
        sleep 20  # 等待 20 秒后再次尝试
    fi
done
if [[ $retry_count -eq $max_retries ]]; then
    echo "Maximum retries reached, giving up."
    exit 1
fi
ssh -t -i ${ssh_file_path} ${hadoop_user}@${hadoop_host} <<remotessh
  echo "hadoop fs -put -f ${FILE} ${target_path}"

  hdfs dfs -mkdir -p ${target_path}
  hadoop fs -put -f ${FILE} ${target_path}
  wait

  echo "hive同步分区中"

  echo "删除源文件中"



  if test -f "${FILE}"; then
    echo "执行rm ${FILE}"
    rm ${FILE}
    wait
    echo "执行rm ${local_path}/${execution_date}_*.json"
    rm ${local_path}/${execution_date}_*.json
  fi

  echo "执行成功，程序结束"



remotessh

