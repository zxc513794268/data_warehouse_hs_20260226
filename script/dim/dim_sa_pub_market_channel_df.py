#!/usr/bin/python
# -*- coding: utf-8 -*-
## **************************************************************************
# ** Program Name          : dim_s_pub_market_channel_df.py
# ** Program Version       : V1.0.0
# ** Function Description  : dim层开发脚本
# ** Business Description  : 归因渠道维度表
# ** Parameter Description :
# ** Execution Frequency   : day
# ** Author                : @phil
# ** Create Date           : 2023-03-08
# ** Data Source           : ods_mal_channel_market_channel_df,ods_mal_channel_market_channel_org_df
# ** Log                   :
## **************************************************************************


#生产路径建表ddl

#	CREATE EXTERNAL TABLE `tickrs_dim.dim_sa_pub_market_channel_df`(
#	  `sell_channel`               string         COMMENT '渠道号',
#	  `channel_name`               string         COMMENT '渠道名称',
#	  `channel_type`               string         COMMENT '渠道类型',
#	  `district`                   string         COMMENT '地区',
#	  `department`                 string         COMMENT '部门',
#	  `mask_id`                    string         COMMENT 'MASKID',
#	  `code`                       string         COMMENT '邀请码',
#	  `channel_level`              string         COMMENT '渠道等级',
#	  `parent_id1`                 string         COMMENT '一级父渠道号',
#	  `parent_id1_name`            string         COMMENT '一级父渠道名',
#	  `parent_id2`                 string         COMMENT '二级父渠道号',
#	  `parent_id2_name`            string         COMMENT '二级父渠道名',
#	  `parent_id3`                 string         COMMENT '三级父渠道号',
#	  `parent_id3_name`            string         COMMENT '三级父渠道名',
#	  `channel_updated_by`         string         COMMENT '渠道更新人',
#	  `channel_updated_time`       string         COMMENT '渠道更新时间',
#	  `channel_created_by`         string         COMMENT '渠道创建人',
#	  `channel_created_time`       string         COMMENT '渠道创建时间',
#	  `created_time`               timestamp COMMENT '创建时间',
#	  `updated_time`               timestamp COMMENT '更新时间')
#	COMMENT '渠道维度表'
#	ROW FORMAT SERDE
#	  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
#	STORED AS INPUTFORMAT
#	  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
#	OUTPUTFORMAT
#	  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
#	LOCATION
#	  'oss://mas-hs-onedata/data/tickrs_dim/dim_ma_pub_market_channel_df'

from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dim_sa_pub_market_channel_df").enableHiveSupport().getOrCreate()


    ####====================================================================== Parameter ===================================================================================================####

    # User-defined  variable
    last_date = str(sys.argv[1])
    dim='sahm_dim'
    ods='sahm_ods'
    target_table = 'dim_sa_pub_market_channel_df'
    t_market_channel='ods_ksa_channel_market_channel_df'
    t_market_channel_org = 'ods_ksa_channel_market_channel_org_df'


    #渠道表ods_mal_channel_market_channel_df 和渠道组织表ods_mal_channel_market_channel_org_df关联，拿到渠道的层级和父渠道
    t_market_channel_union_org=f'''
        SELECT  channel.id
               ,channel.name
               ,channel.`type`
               ,channel.code
               ,channel.mask_id
               ,org.id   AS orgid
               ,org.`level`
               ,org.name AS depname
               ,org.region_id
               ,org.parent_id
               ,channel.updated_by
               ,channel.updated_time
               ,channel.created_by
               ,channel.created_time
        FROM
        (
            SELECT  id
                   ,org_id
                   ,name
                   ,`type`
                   ,code
                   ,mask_id
                   ,updated_by
                   ,updated_time
                   ,created_by
                   ,created_time
            FROM {ods}.{t_market_channel}
            WHERE ds = '{last_date}'
        ) channel
        LEFT JOIN
        (
            SELECT  id
                   ,`level`
                   ,name
                   ,region_id
                   ,parent_id
            FROM {ods}.{t_market_channel_org}
            WHERE ds = '{last_date}'
        ) org
        ON channel.org_id = org.id
        WHERE channel.org_id <> 0

'''

   #根据渠道所属层级及父渠道id,循环追溯渠道所属的部门，一级渠道，二级渠道等数据
    dim_market_channel_inf=f"""
        SELECT  channel_org.id
               ,channel_org.name
               ,channel_org.`type`
               ,case channel_org.`type` when  1 then 'organic'
                                        when  2 then 'non-organic'
                else channel_org.`type` end
               ,channel_dis.name                                                        AS district
               ,CASE WHEN channel_org.`level` = 0 THEN channel_org.name
                     WHEN channel_org.`level` = 1 THEN channel_org1.name
                     WHEN channel_org.`level` = 2 THEN channel_org2.name
                     WHEN channel_org.`level` = 3 THEN channel_org3.name
                     WHEN channel_org.`level` = 4 THEN channel_org4.name END            AS department
               ,channel_org.mask_id
               ,channel_org.code
               ,channel_org.`level`
               ,CASE WHEN channel_org.`level` = 1 THEN channel_org.orgid
                     WHEN channel_org.`level` = 2 THEN channel_org1.id
                     WHEN channel_org.`level` = 3 THEN channel_org2.id
                     WHEN channel_org.`level` = 4 THEN channel_org3.id  ELSE null END   AS parent_id1
               ,CASE WHEN channel_org.`level` = 1 THEN channel_org.depname
                     WHEN channel_org.`level` = 2 THEN channel_org1.name
                     WHEN channel_org.`level` = 3 THEN channel_org2.name
                     WHEN channel_org.`level` = 4 THEN channel_org3.name  ELSE null END AS parent_id1_name
               ,CASE WHEN channel_org.`level` = 2 THEN channel_org.orgid
                     WHEN channel_org.`level` = 3 THEN channel_org1.id
                     WHEN channel_org.`level` = 4 THEN channel_org2.id  ELSE null END   AS parent_id2
               ,CASE WHEN channel_org.`level` = 2 THEN channel_org.depname
                     WHEN channel_org.`level` = 3 THEN channel_org1.name
                     WHEN channel_org.`level` = 4 THEN channel_org2.name  ELSE null END AS parent_id2_name
               ,CASE WHEN channel_org.`level` = 3 THEN channel_org.orgid
                     WHEN channel_org.`level` = 4 THEN channel_org1.id  ELSE null END   AS parent_id3
               ,CASE WHEN channel_org.`level` = 3 THEN channel_org.depname
                     WHEN channel_org.`level` = 4 THEN channel_org1.name  ELSE null END AS parent_id3_name
               ,channel_org.updated_by
               ,channel_org.updated_time
               ,channel_org.created_by
               ,channel_org.created_time
               ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')
               ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')
        FROM t_market_channel_union_org channel_org
        LEFT JOIN
        (
            SELECT  id
                   ,name
            FROM {ods}.{t_market_channel_org}
            WHERE ds = '{last_date}'
            AND level = -1
        ) channel_dis
        ON channel_org.region_id = channel_dis.id
        LEFT JOIN
        (
            SELECT  id
                   ,parent_id
                   ,name
            FROM {ods}.{t_market_channel_org}
            WHERE ds = '{last_date}'
        ) channel_org1
        ON channel_org.parent_id = channel_org1.id
        LEFT JOIN
        (
            SELECT  id
                   ,parent_id
                   ,name
            FROM {ods}.{t_market_channel_org}
            WHERE ds = '{last_date}'
        ) channel_org2
        ON channel_org1.parent_id = channel_org2.id
        LEFT JOIN
        (
            SELECT  id
                   ,parent_id
                   ,name
            FROM {ods}.{t_market_channel_org}
            WHERE ds = '{last_date}'
        ) channel_org3
        ON channel_org2.parent_id = channel_org3.id
        LEFT JOIN
        (
            SELECT  id
                   ,name
            FROM {ods}.{t_market_channel_org}
            WHERE ds = '{last_date}'
        ) channel_org4
        ON channel_org3.parent_id = channel_org4.id;

     """




    insert_dim_market_channel_inf=f"""
    INSERT OVERWRITE TABLE {dim}.{target_table}
       (select * from dim_market_channel_inf  )
     """





    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    spark.sql(t_market_channel_union_org).createTempView('t_market_channel_union_org')
    spark.sql(dim_market_channel_inf).createTempView('dim_market_channel_inf')
    spark.sql(insert_dim_market_channel_inf)


main()
