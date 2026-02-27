#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_dim"

# Hive表名
HIVE_TBL="dim_sa_pub_merchant_channel_di"
# S3数据路径 eg:s3a://hsonedata-uat/batch/

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_dim}"
# 导入startrocks表名
SR_TBL="dim_sa_pub_merchant_channel_di"

# 导入startrocks列,脚本只会导入HIVE最新分区的数据
QUERY_SQL="
SELECT
  merchant_id,
  channel_id,
  merchant_name,
  merchant_phone,
  merchant_email,
  settlement_type_init,
  settlement_type,
  paid_category_init,
  paid_category,
  paid_mode_init,
  paid_mode,
  kol_inviter_id,
  mcn,
  account_manager,
  recalc_type,
  media_platform,
  promo_path_type,
  promo_goal_type,
  create_time,
  update_time
FROM ${HIVE_DB}.${HIVE_TBL}
where ds = (select max(ds) from ${HIVE_DB}.${HIVE_TBL})
and concat(merchant_id,channel_id) is not null
"

# 导入startrocks数据过滤条件
SR_WHERE=""

# SET命令:源文件不存在etl_date字段，使用set导入数据将源文件某一列按照函数进行转化
SR_SET=""

#执行hive表数据导入前，确认文件是否存在
CHECH_PATH='True'
checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"



# 执行前置SQL
PRE_SQL="TRUNCATE TABLE ${SR_DB}.${SR_TBL}"



#执行加载
streamLoad
