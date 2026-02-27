--@author:   junpeng.quan
--@time:     2024/7/24 17:09
--@version:  1.0.0
--@desc:     
--@modify:   

CREATE EXTERNAL TABLE `sahm_ads`.`ads_sa_email_ops_trade_week_data_wi`(
     `index_type`   STRING    COMMENT  '指标大类'
    ,`index_desc`   STRING    COMMENT  '指标子类'
    ,`index_value`  STRING    COMMENT  '值'
    ,`created_time` timestamp COMMENT  '创建时间')
    COMMENT '沙特运营周报'
    PARTITIONED BY (
        `ds` STRING)
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';