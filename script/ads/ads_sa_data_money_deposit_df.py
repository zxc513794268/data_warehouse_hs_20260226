#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_data_money_deposit_df.py
# Program Version       : V1.00
# Function Description  : ads层开发脚本
# Business Description  : 首入金转化
# Parameter Description :
# Execution Frequency   ：day
# Author                : phil
# Create Date           : 2023/8/29
# Data Source           :dwd_sas_agt_member_money_deposit_df,dim_sa_pub_trade_date_df
# Log                   :
# **************************************************************************************************
#CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_money_deposit_df(
#     `init_date`                    STRING        COMMENT  '营业日期'
#    ,`first_deposit_account`        BIGINT        COMMENT  '首次入金发起人数'
#    ,`first_deposit_suss_account`   BIGINT        COMMENT  '首次入金发起成功人数'
#    ,`first_deposit_suss_rate`      DECIMAL(32,9) COMMENT  '首次发起成功率（人数）'
#    ,`deposit_count`                BIGINT        COMMENT  '入金发起次数'
#    ,`deposit_account_count`        BIGINT        COMMENT  '入金发起人数'
#    ,`deposit_suss_count`           BIGINT        COMMENT  '入金发起成功次数'
#    ,`deposit_account_suss_count`   BIGINT        COMMENT  '入金发起成功人数'
#    ,`deposit_suss_count_rate`      DECIMAL(32,9) COMMENT  '入金发起成功率（次数）'
#    ,`deposit_suss_account_avg`     DECIMAL(32,9) COMMENT  '入金成功人数人均发起次数'
#    ,`deposit_unsuss_count`         BIGINT        COMMENT  '入金发起未成功次数'
#    ,`deposit_account_unsuss_count` BIGINT        COMMENT  '入金发起未成功人数'
#    ,`deposit_unsuss_account_avg`   DECIMAL(32,9) COMMENT  '入金发起未成功人均次数'
#    ,`created_by`                   STRING        COMMENT  '创建人'
#    ,`updated_by`                   STRING        COMMENT  '更新人'
#    ,`created_time`                 STRING        COMMENT  '创建时间'
#    ,`updated_time`                 STRING        COMMENT  '更新时间')
#COMMENT '首入金转化'
#PARTITIONED BY (
#`ds` STRING)
#ROW FORMAT SERDE
#'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
#STORED AS INPUTFORMAT
#'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
#OUTPUTFORMAT
#'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
#LOCATION
#'s3://sa-hs-onedata-feature/batch/sahm_ads/ads_sa_data_money_deposit_df';

import sys
import datetime

from pyspark.sql import SparkSession


def main():
    spark = SparkSession.builder.appName("ads_sa_data_money_deposit_df").enableHiveSupport().getOrCreate()

    # 获取传入参数
    execution_date = str(sys.argv[1])

    dwd = "sahm_dwd"
    ads = "sahm_ads"
    dim='sahm_dim'

    target_table = "ads_sa_data_money_deposit_df"
    member_money_deposit = "dwd_sas_agt_member_money_deposit_df"
    pub_trade_date = "dim_sa_pub_trade_date_df"
    date1 = (datetime.datetime.strptime(execution_date, "%Y-%m-%d") - datetime.timedelta(days=1)).strftime("%Y-%m-%d")

    date7 = (datetime.datetime.strptime(execution_date, "%Y-%m-%d") - datetime.timedelta(days=7)).strftime("%Y-%m-%d")


 #首入金成功用户,获取首入金成功时间
    member_first_money_deposit_suss = f"""
    SELECT 
     id
     ,member_id
     ,created_date
     ,end_date
     ,status
    from
    (
        SELECT 
            id
            ,member_id
            ,created_date
            ,end_date
            ,status
            ,row_number() OVER(PARTITION BY member_id ORDER BY end_date) nu
        from 
            {dwd}.{member_money_deposit}
        where status=2    
    ) a
    where
    nu = 1
    """

    #获取小于首入金成功时间的入金记录，算首入金发起
    member_first_money_deposit_list = f"""
    SELECT 
     a.id
     ,a.member_id
     ,a.created_date
     ,a.status
     ,if(a.status=2,1,0) is_suss  --入金成功状态
     ,to_date(a.created_date) as init_date
     ,if(a.created_date<=b.end_date or b.end_date is null,1,0) is_first
    from
     {dwd}.{member_money_deposit} a 
     left join member_first_money_deposit_suss b on a.member_id=b.member_id
    """

  # #首入金的用户和入金id
  #   member_first_money_deposit = f"""
  #   SELECT
  #    id
  #    ,member_id
  #    ,created_date
  #    ,end_date
  #    ,status
  #    ,if(status=2,1,0) is_suss  --入金成功状态
  #    ,to_date(created_date) as init_date
  #   from
  #   (
  #       SELECT
  #           id
  #           ,member_id
  #           ,created_date
  #           ,end_date
  #           ,status
  #           ,row_number() OVER(PARTITION BY member_id ORDER BY created_date) nu
  #       from
  #           {dwd}.{member_money_deposit}
  #   ) a
  #   where
  #   nu = 1
  #   """

    first_money_deposit_row = f"""
    SELECT 
     init_date
     ,count(*) as first_deposit_account  --首入金用户数
     ,sum(is_suss) as first_deposit_suss_account --首入金成功用户数
     ,sum(is_suss)/count(*) as first_deposit_suss_rate  --首入金发起成功率
    from (
     select 
        init_date
        ,member_id
        ,max(is_suss) is_suss
    from member_first_money_deposit_list
    where is_first=1
    group by
     init_date
     ,member_id) a
    group by init_date
    """


    #近7天入金id和用户
    member_money_deposit = f"""
    SELECT 
     id
     ,member_id
     ,created_date
     ,end_date
     ,status
     ,if(status=2,1,0) is_suss  --入金成功状态
     ,if(status=3,1,0) is_fail  --入金失败状态
     ,to_date(created_date) as init_date
    from 
     {dwd}.{member_money_deposit}
    where  to_date(created_date)>='{date7}' 
    """
    #入金发起人数
    member_money_deposit_account = f"""
     select 
        init_date
        ,count(*) deposit_account_count
     from (
        SELECT 
            init_date
            ,member_id
        from 
            member_money_deposit
        group by
         init_date
         ,member_id) a 
     group by init_date
     """
    #入金发起成功人数
    member_money_deposit_suss = f"""
     select 
        init_date
        ,count(*) deposit_account_suss_count
     from (
        SELECT 
            init_date
            ,member_id
        from 
            member_money_deposit
        where
          is_suss=1
        group by
         init_date
         ,member_id) a 
     group by init_date
     """
    #入金发起未成功人数
    member_money_deposit_unsuss = f"""
     select 
        init_date
        ,count(*) deposit_account_unsuss_count
     from (
        SELECT 
            init_date
            ,member_id
        from 
            member_money_deposit
        where
          is_fail=1
        group by
         init_date
         ,member_id) a 
     group by init_date
     """


    money_deposit_row  = f"""
     SELECT 
      init_date
      ,count(*) as deposit_count  --入金发起次数
      ,sum(is_suss) as deposit_suss_count  --入金发起成功次数
      ,count(*)/sum(is_suss)  as deposit_suss_count_rate   --入金发起成功率(次数)
      ,sum(is_fail) as deposit_unsuss_count   --入金发起未成功次数
     from
      member_money_deposit
     group by init_date
     """





    # 更新7天前数据
    #日历表做主表,取近7天自然日
    inser_sql = f"""
        INSERT OVERWRITE TABLE {ads}.{target_table} (
        SELECT  n_date.trade_date                                                AS init_date
               ,nvl(first_dr.first_deposit_account,0)                            AS first_deposit_account --首次入金发起人数
               ,nvl(first_dr.first_deposit_suss_account,0)                       AS first_deposit_suss_account --首次入金发起成功人数
               ,nvl(first_dr.first_deposit_suss_rate,0)                          AS first_deposit_suss_rate --首入金发起成功率（人数）
               ,nvl(dr.deposit_count,0)                                          AS deposit_count --入金发起次数
               ,nvl(mda.deposit_account_count,0)                                 AS deposit_account_count --入金发起人数
               ,nvl(dr.deposit_suss_count,0)                                     AS deposit_suss_count --入金发起成功次数
               ,nvl(mds.deposit_account_suss_count,0)                            AS deposit_account_suss_count --入金发起成功人数
               ,nvl(dr.deposit_suss_count/dr.deposit_count,0)                    AS deposit_suss_count_rate --入金发起成功率（次数）
               ,nvl(dr.deposit_suss_count/mds.deposit_account_suss_count,0)      AS deposit_suss_account_avg --入金成功人数人均发起次数
               ,nvl(dr.deposit_unsuss_count,0)                                   AS deposit_unsuss_count --入金发起未成功次数
               ,nvl(mdus.deposit_account_unsuss_count ,0)                        AS deposit_account_unsuss_count --入金发起未成功人数
               ,nvl(dr.deposit_unsuss_count/mdus.deposit_account_unsuss_count,0) AS deposit_unsuss_account_avg --入金发起未成功人均次数
               ,'system'                                                         AS created_by
               ,'system'                                                         AS updated_by
               ,current_timestamp()                                              AS created_time
               ,current_timestamp()                                              AS updated_time
               ,'{execution_date}'                                               AS ds
        FROM
        (
        	SELECT  trade_date
        	FROM {dim}.{pub_trade_date}
        	WHERE trade_date >= '{date7}'
        	AND trade_date <= '{execution_date}'
        ) n_date
        LEFT JOIN first_money_deposit_row first_dr
        ON n_date.trade_date = first_dr.init_date
        LEFT JOIN money_deposit_row dr
        ON n_date.trade_date = dr.init_date
        LEFT JOIN member_money_deposit_account mda
        ON n_date.trade_date = mda.init_date
        LEFT JOIN member_money_deposit_suss mds
        ON n_date.trade_date = mds.init_date
        LEFT JOIN member_money_deposit_unsuss mdus
        ON n_date.trade_date = mdus.init_date
        UNION
        SELECT  init_date
               ,first_deposit_account
               ,first_deposit_suss_account
               ,first_deposit_suss_rate
               ,deposit_count
               ,deposit_account_count
               ,deposit_suss_count
               ,deposit_account_suss_count
               ,deposit_suss_count_rate
               ,deposit_suss_account_avg
               ,deposit_unsuss_count
               ,deposit_account_unsuss_count
               ,deposit_unsuss_account_avg
               ,created_by
               ,updated_by
               ,created_time
               ,updated_time
               ,'{execution_date}' AS ds
        FROM {ads}.{target_table}
        WHERE ds = '{date1}'
        AND init_date < '{date7}')
    """



    spark.sql(member_first_money_deposit_suss).createOrReplaceTempView("member_first_money_deposit_suss")
    spark.sql(member_first_money_deposit_list).createOrReplaceTempView("member_first_money_deposit_list")
    spark.sql(first_money_deposit_row).createOrReplaceTempView("first_money_deposit_row")
    spark.sql(member_money_deposit).createOrReplaceTempView("member_money_deposit")
    spark.sql(member_money_deposit_account).createOrReplaceTempView("member_money_deposit_account")


    spark.sql(member_money_deposit_suss).createOrReplaceTempView("member_money_deposit_suss")
    spark.sql(member_money_deposit_unsuss).createOrReplaceTempView("member_money_deposit_unsuss")
    spark.sql(money_deposit_row).createOrReplaceTempView("money_deposit_row")


    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(inser_sql)


main()








