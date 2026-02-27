CREATE EXTERNAL TABLE `sahm_ads`.`ads_sa_data_mkt_msg_send_data_di`(
      `init_date`         STRING COMMENT  '数据日期(根据创建时间)'
    ,`comm_type`         INT    COMMENT  '通道类型: 1.短信\; 2.Andorid Push\; 3.iOS Push\; 4.站内信\; 5.邮件'
    ,`comm_sub_type`     INT    COMMENT  '通道子类型'
    ,`biz_type`          INT    COMMENT  '业务id'
    ,`msg_template_id`   INT    COMMENT  '消息模板id'
    ,`msg_task_id`       INT    COMMENT  '消息计划id'
    ,`task_name`         STRING COMMENT  '发送任务名称'
    ,`send_option`       INT    COMMENT  '发送性质: 1.通知类消息; 2.营销类消息; 3.资讯类消息'
    ,`total_count`       BIGINT COMMENT  '总发送人数'
    ,`success_count`     BIGINT COMMENT  '成功发送数量'
    ,`status`            INT    COMMENT  '状态: 0.已删除; 1.已创建; 2.准备中; 3.待发送; 4.发送中; 5. 发送完成; 6. 异常; 7. 暂停; 8. 待审核; 9. 审核驳回; 10. 终止'
    ,`do_send_time`      STRING    COMMENT  '执行发送的时间'
    ,`created_date`      STRING COMMENT  '记录创建时间'
    ,`updated_date`      STRING COMMENT  '记录更新时间'
    ,`source_table_name` STRING COMMENT  '源表名'
)
    COMMENT 'data营销推送看板-应推人数据'
    PARTITIONED BY (
        `ds` STRING)
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';