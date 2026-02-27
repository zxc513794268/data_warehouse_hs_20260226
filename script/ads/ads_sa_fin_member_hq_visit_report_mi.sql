--@author:   junpeng.quan
--@time:     2025/9/01 15:40
--@version:  1.0.0
--@desc:     沙特行情权限分配及上报数据-财务，需求文档: https://e5mgsch64p.feishu.cn/docx/D3Ofd32KKoXYbexVs5HcjGhonBd
--@modify:
-- ads_sa_crm_report_client_info_01_mi
-- ads_sa_crm_report_client_info_02_mi
-- dwd_sas_trd_member_hq_permission_log_di
-- dwd_sas_agt_member_hq_permission_df
-- dwd_mkt_member_coupon_df
-- dwd_mkt_coupon_template_df
-- dwd_sa_mkt_coupon_field_i18n_df
-- dwd_sa_trd_mall_order_item_di
-- dwd_sa_pty_mall_product_df
-- dwd_sa_pty_mall_quote_product_i18n_df

-- 行情上报数据，两部分来源需要汇总到一起
CREATE OR REPLACE TEMPORARY VIEW v_hq_visit_log AS
(
SELECT created_date                                                             AS init_date
     , member_id
     , hs_no                                                                    AS sahm_id
     , month
     , start_time
     , end_time
     , first_visit_flag
     , product_name
     , CASE
           WHEN product_name = 'Nasdaq Basic'             THEN 1
           WHEN product_name = 'TotalView'                THEN 4
           WHEN product_name = 'Best Price Private Use'   THEN 5
           WHEN product_name = 'Market Depth Private Use' THEN 6
           WHEN product_name = 'Premium Private Use'      THEN 7
           ELSE product_name END                                                AS permission
     , SEQUENCE(TO_DATE(start_time, 'yyyyMMdd'), TO_DATE(end_time, 'yyyyMMdd')) AS hq_visit_dates
FROM sahm_ads.ads_sa_crm_report_client_info_01_mi
WHERE ds = '${month}'
UNION ALL
SELECT created_date                                                                         AS init_date
     , member_id
     , hs_no                                                                                AS sahm_id
     , month
     , start_time
     , end_time
     , first_visit_flag
     , IF(product_name = 'NYSE CTA', CONCAT(product_name, '-', product_type), product_name) AS product_name
     , CASE
           WHEN product_name IN ('Nasdaq UTP', 'NYSE CTA') THEN 2
           WHEN product_name = 'NONPRO'                    THEN 11
           ELSE product_name END                                                            AS permission
     , SEQUENCE(TO_DATE(start_time, 'yyyyMMdd'), TO_DATE(end_time, 'yyyyMMdd'))             AS hq_visit_dates
FROM sahm_ads.ads_sa_crm_report_client_info_02_mi
WHERE ds = '${month}'
    );


-- 行情权限变动log处理
CREATE OR REPLACE TEMPORARY VIEW v_hq_permission_log AS
SELECT l.id
     , l.member_id
     , l.permission
     , l.oper_action
     , l.days
     , l.oper_source
     , l.source_id
     , l.remark
     , l.created_date
     , l.created_by
     , l.features
     , GET_JSON_OBJECT(l.features, '$.startTime')    AS start_time
     , GET_JSON_OBJECT(l.features, '$.endTime')      AS end_time
     , GET_JSON_OBJECT(l.features, '$.oldStartTime') AS old_start_time
     , GET_JSON_OBJECT(l.features, '$.oldEndTime')   AS old_end_time
     , FROM_UNIXTIME(
        UNIX_TIMESTAMP(GET_JSON_OBJECT(l.features, '$.endTime'),
                       'yyyy-MM-dd HH:mm:ss') -
        l.days * 24 * 3600,
        'yyyy-MM-dd HH:mm:ss'
       )                                             AS actual_start_time
     , p.start_date                                  AS permission_start_time
     , p.end_date                                    AS permission_end_time
FROM sahm_dwd.dwd_sas_trd_member_hq_permission_log_di l
LEFT JOIN (
              SELECT member_id
                   , permission
                   , start_date
                   , end_date
              FROM sahm_dwd.dwd_sas_agt_member_hq_permission_df
              WHERE status = 1
                AND device_type = 1
          ) p
ON l.member_id = p.member_id AND l.permission = p.permission
WHERE l.ds <= '${ds}'
  AND l.oper_action IN (1, 2, 3)
  AND l.device_type = 1
  AND l.days <> 0;


-- 对退订退订数据进行处理，有多次退订的进行合并
CREATE OR REPLACE TEMPORARY VIEW v_hq_permission_cancel_log AS
SELECT member_id
     , permission
     , new_end_time
     , MIN(id)       AS min_cancel_id
     , MIN(end_time) AS min_end_time
FROM (
         SELECT id
              , member_id
              , permission
              , end_time
              , FROM_UNIXTIME(
                 UNIX_TIMESTAMP(end_time, 'yyyy-MM-dd HH:mm:ss') + total_days * 24 * 3600,
                 'yyyy-MM-dd HH:mm:ss'
                ) AS new_end_time
         FROM (
                  SELECT id
                       , member_id
                       , permission
                       , end_time
                       , SUM(days)
                             OVER (PARTITION BY member_id, permission ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS total_days
                  FROM v_hq_permission_log
                  WHERE oper_action = 3
              )
     )
GROUP BY 1
       , 2
       , 3;

-- 根据新的行情溯源规则对行情变更日志进行处理
CREATE OR REPLACE TEMPORARY VIEW v_hq_permission_log_remix AS
SELECT id
     , member_id
     , permission
     , oper_action
     , days
     , oper_source
     , source_id
     , remark
     , created_date
     , created_by
     , features
     , permission_start_time
     , permission_end_time
     , CASE
           WHEN actual_start_time IS NOT NULL THEN actual_start_time
           WHEN id = min_id                   THEN SUBSTR(created_date, 1, 19)
           ELSE CONCAT(DATE_FORMAT(DATE_SUB(COALESCE(min_start_time, permission_start_time), CAST(total_days AS INT)),
                                   'yyyy-MM-dd'), ' 23:59:59') END AS start_time
     , CASE
           WHEN last_end_time BETWEEN actual_start_time AND end_time THEN last_end_time
           WHEN end_time IS NOT NULL                                 THEN end_time
           WHEN id = min_id                                          THEN CONCAT(
                   DATE_FORMAT(DATE_ADD(created_date, days - 1), 'yyyy-MM-dd'),
                   ' 23:59:59')
           ELSE CONCAT(DATE_FORMAT(DATE_SUB(COALESCE(min_start_time, permission_start_time),
                                            CAST(total_days AS INT) - days), 'yyyy-MM-dd'),
                       ' 23:59:59') END                            AS end_time
FROM (
         SELECT l1.id
              , l1.member_id
              , l1.permission
              , l1.oper_action
              , l1.days
              , l1.oper_source
              , l1.source_id
              , l1.remark
              , l1.created_date
              , l1.created_by
              , l1.features
              , l1.start_time
              , l1.end_time
              , l1.actual_start_time
              , l2.min_end_time
              , l1.permission_start_time
              , l1.permission_end_time
              , LAST_VALUE(l2.min_end_time, TRUE)
                           OVER (PARTITION BY l1.member_id, l1.permission ORDER BY l1.id DESC)                                  AS last_end_time
              , MIN(l1.actual_start_time)
                    OVER (PARTITION BY l1.member_id, l1.permission)                                                             AS min_start_time
              , SUM(days)
                    OVER (PARTITION BY l1.member_id, l1.permission, IF(l1.actual_start_time IS NULL, 1, 0) ORDER BY l1.id DESC) AS total_days
              , MIN(id) OVER (PARTITION BY l1.member_id, l1.permission)                                                         AS min_id
         FROM v_hq_permission_log l1
         LEFT JOIN v_hq_permission_cancel_log l2
         ON l1.id = l2.min_cancel_id
         WHERE (l1.oper_action IN (1, 2) OR (l1.oper_action = 3 AND l2.min_cancel_id IS NOT NULL))
     )
WHERE oper_action IN (1, 2)
  AND (end_time <= last_end_time OR last_end_time BETWEEN actual_start_time AND end_time OR last_end_time IS NULL)
;


-- 关联行情权限相关数据，部分逻辑需确认后再写
CREATE OR REPLACE TEMPORARY VIEW v_hq_permission_change_detail AS
SELECT hvl.init_date
     , hvl.member_id
     , hvl.sahm_id
     , hvl.month
     , hvl.start_time
     , hvl.end_time
     , hvl.product_name
     , hpl.start_time AS attribution_start_time
     , hpl.end_time   AS attribution_end_time
     , hpl.permission_start_time
     , hpl.permission_end_time
     , hvl.permission
     , hpl.oper_action
     , hpl.days
     , hpl.oper_source
     , hpl.source_id
     , hpl.remark
     , hpl.ori_created_date
     , hpl.ori_created_by
FROM v_hq_visit_log hvl
LEFT JOIN (
              --     行情权限变更日志表
              SELECT member_id
                   , permission
                   , oper_action
                   , DATEDIFF(end_time, start_time)                   AS days
                   , oper_source
                   , source_id
                   , remark
                   , created_date                                     AS ori_created_date
                   , created_by                                       AS ori_created_by
                   , start_time
                   , end_time
                   , permission_start_time
                   , permission_end_time
                   , SEQUENCE(TO_DATE(start_time), TO_DATE(end_time)) AS hq_permission_dates
              FROM v_hq_permission_log_remix
          ) hpl
ON hvl.member_id = hpl.member_id AND hvl.permission = hpl.permission AND
   ARRAYS_OVERLAP(hvl.hq_visit_dates, hpl.hq_permission_dates);

-- 补充行情权限来源信息
CREATE OR REPLACE TEMPORARY VIEW v_hq_permission_ref AS
SELECT hqc.init_date
     , hqc.member_id
     , hqc.sahm_id
     , hqc.month
     , hqc.start_time
     , hqc.end_time
     , hqc.product_name
     , hqc.attribution_start_time
     , hqc.attribution_end_time
     , hqc.permission_start_time
     , hqc.permission_end_time
     , hqc.permission
     , hqc.oper_action
     , hqc.days
     , hqc.oper_source
     , hqc.source_id
     , COALESCE(i.field_value, mqpi.name) AS source_name
     , hqc.remark
     , hqc.ori_created_date
     , hqc.ori_created_by
FROM v_hq_permission_change_detail hqc
LEFT JOIN (
              SELECT id
                   , coupon_template_id
              FROM sahm_dwd.dwd_mkt_member_coupon_df
              WHERE coupon_type = 2
                AND status = 3
          ) mc
ON hqc.source_id = mc.id AND hqc.oper_source = 2
LEFT JOIN ( -- 卡卷信息
              SELECT id
                   , name_i18n
              FROM sahm_dwd.dwd_mkt_coupon_template_df
              WHERE deleted = 0
          ) ct
ON mc.coupon_template_id = ct.id
LEFT JOIN
(
    SELECT biz_id
         , field_code
         , field_value
    FROM sahm_dwd.dwd_sa_mkt_coupon_field_i18n_df
    WHERE deleted = 0
      AND locale = 'en-US'
) i
ON ct.id = i.biz_id AND ct.name_i18n = i.field_code
LEFT JOIN (
              --     行情商城
              SELECT order_id
                   , product_id
              FROM sahm_dwd.dwd_sa_trd_mall_order_item_di
              WHERE ds <= '${ds}'
          ) mo
ON hqc.source_id = mo.order_id
LEFT JOIN (
              SELECT id
                   , spu_id
              FROM sahm_dwd.dwd_sa_pty_mall_product_df
              WHERE deleted = 0
          ) mp
ON mo.product_id = mp.id
LEFT JOIN (
              SELECT spu_id
                   , name
              FROM sahm_dwd.dwd_sa_pty_mall_quote_product_i18n_df
              WHERE deleted = 0 -- 正常
                AND locale = 'en_US' -- 英文
          ) mqpi
ON mp.spu_id = mqpi.spu_id;


-- 将最终结果数据插入表中
INSERT OVERWRITE TABLE sahm_ads.ads_sa_fin_member_hq_visit_report_mi PARTITION (ds)
SELECT init_date
     , member_id
     , sahm_id
     , month
     , start_time
     , end_time
     , start_time AS                      first_visit_time
     , product_name
     , attribution_start_time
     , attribution_end_time
     , permission_start_time
     , permission_end_time
     , permission
     , oper_action
     , days
     , oper_source
     , source_id
     , source_name
     , remark
     , ori_created_date
     , ori_created_by
     , SUBSTR(CURRENT_TIMESTAMP(), 1, 19) created_time
     , '${month}' AS                      ds
FROM v_hq_permission_ref;