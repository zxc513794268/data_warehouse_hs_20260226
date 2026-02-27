EXECUTION_DATE=$1
ENV=$2
hive_db=""
hive_table="ads_get_sahm_stock_info" #
# spark-submit --master yarn --deploy-mode cluster  --conf spark.yarn.dist.archives=oci://sahm-hs-onedata-prod@ax3kxp5i6fok/aigc/op_1122.zip#python310 --conf spark.pyspark.driver.python=./python310/op/bin/python3.10 --conf spark.pyspark.python=./python310/op/bin/python3.10 --driver-memory 8g --executor-memory 16g --executor-cores 2 oci://sahm-hs-onedata-prod@ax3kxp5i6fok/ads/ads_get_sahm_stock_info.py --env beta --ds 2024-05-13

#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
args="--env ${ENV} --ds ${EXECUTION_DATE}"
source ${airflow_home}/template/spark/spark.sh
spark_conf="--conf spark.yarn.dist.archives=${bucket_path}/aigc/op_1122.zip#python310 --conf spark.pyspark.driver.python=./python310/op/bin/python3.10 --conf spark.pyspark.python=./python310/op/bin/python3.10"

echo "args:${args}"
echo "kwargs:${kwargs}"


sparkJob