#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_data_member_advertising_df"
# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_data_member_advertising_df"
BATCH_SIZE=20000
# 导入startrocks列
SR_COL="
af_install_date
,af_install_country
,af_install_campainid
,af_install_partner
,af_install_mediasource
,init_date
,appsflyer_id
,member_id
,hs_no
,account_owner_id
,user_name
,af_reg_date
,is_af_reg
,af_reg_campainid
,af_reg_partner
,af_reg_mediasource
,af_first_login_date
,is_af_login
,af_first_open_date
,is_af_open
,af_open_campainid
,af_open_partner
,af_open_mediasource
,af_open_date_sa
,af_open_campainid_sa
,af_open_partner_sa
,af_open_mediasource_sa
,af_open_date_us
,af_open_campainid_us
,af_open_partner_us
,af_open_mediasource_us
,af_deposit_date
,is_af_first_deposit
,af_deposit_campainid
,af_deposit_partner
,af_deposit_mediasource
,af_deposit_amount
,af_deposit_cnt
,af_total_deposit_amount
,af_transfer_date
,is_af_first_transfer
,af_transfer_campainid
,af_transfer_partner
,af_transfer_mediasource
,af_transfer_amount
,af_transfer_cnt
,af_total_transfer_amount
,af_assets_in_date
,is_af_first_assets_in
,af_assets_in_campainid
,af_assets_in_partner
,af_assets_in_mediasource
,af_assets_in_amount
,af_assets_in_cnt
,af_total_assets_in_amount
,attribution_channel
,reg_date
,is_reg
,reg_channel
,reg_attribution_channel
,login_date
,is_login
,open_date
,is_open
,open_channel
,open_attribution_channel
,deposit_date
,is_deposit
,deposit_channel
,deposit_attribution_channel
,deposit_balance
,deposit_cnt
,deposit_total_balance
,transfer_date
,is_transfer
,transfer_cnt
,transfer_balance
,transfer_total_balance
,assets_in_date
,is_assets_in
,assets_in_balance
,assets_in_cnt
,assets_in_total_balance
,created_by
,updated_by
,created_time
,updated_time
"

# 导入startrocks数据过滤条件
SR_WHERE=""

# SET命令:源文件不存在etl_date字段，使用set导入数据将源文件某一列按照函数进行转化
SR_SET=""

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"



# 执行前置SQL
PRE_SQL="TRUNCATE TABLE ${SR_DB}.${SR_TBL}"



#执行加载
streamLoad
