CREATE TABLE  `sahm_ads`.`ads_sa_data_mkt_msg_send_data_di` (
      `init_date`         DATE COMMENT  '数据日期(根据创建时间)'
    ,`comm_type`         INT    COMMENT  '通道类型: 1.短信; 2.Andorid Push; 3.iOS Push; 4.站内信; 5.邮件'
    ,`comm_sub_type`     INT    COMMENT  '通道子类型'
    ,`biz_type`          INT    COMMENT  '业务id'
    ,`msg_template_id`   INT    COMMENT  '消息模板id'
    ,`msg_task_id`       INT    COMMENT  '消息计划id'
    ,`task_name`         VARCHAR(1500) COMMENT  '发送任务名称'
    ,`send_option`       INT    COMMENT  '发送性质: 1.通知类消息; 2.营销类消息; 3.资讯类消息'
    ,`total_count`       BIGINT COMMENT  '总发送人数'
    ,`success_count`     BIGINT COMMENT  '成功发送数量'
    ,`status`            INT    COMMENT  '状态: 0.已删除; 1.已创建; 2.准备中; 3.待发送; 4.发送中; 5. 发送完成; 6. 异常; 7. 暂停; 8. 待审核; 9. 审核驳回; 10. 终止'
    ,`do_send_time`      DATETIME    COMMENT  '执行发送的时间'
    ,`created_date`      DATETIME COMMENT  '记录创建时间'
    ,`updated_date`      DATETIME COMMENT  '记录更新时间'
    ,`source_table_name` VARCHAR(50) COMMENT  '源表名'
) ENGINE=OLAP
DUPLICATE KEY(`init_date`)
COMMENT "营销推送看板数据"
PARTITION BY RANGE(init_date)(
    START ("2023-10-01") END ("2024-08-01") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(`init_date`) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p",
    "enable_persistent_index" = "false"
);