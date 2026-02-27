CREATE VIEW view_user_deposit_and_open_account (
  `member_id` COMMENT "用户id",
  `name` COMMENT "用户名字",
  `english_name` COMMENT "客户英文名",
  `hs_no` COMMENT "华盛号",
  `deposit_status` COMMENT "入金状态",
  `kh_status` COMMENT "开户状态",
  `opened_time` COMMENT "开户时间",
  `created_date` COMMENT "注册时间",
  `add_amount_sar` COMMENT "入金金额",
  `add_amount_usd` COMMENT "入金金额",
  `have_over_seven_coupon` COMMENT "是否有超过7天的卡券. 0: 没有. 1有" ,
  channel_ad comment "是否是开户归因广告渠道 0:否 1是"
) COMMENT "VIEW" AS
SELECT
  `base`.`member_id`,
  `base`.`name`,
  `base`.`english_name`,
  `base`.`hs_no`,
  `base`.`deposit_status`,
  `base`.`kh_status`,
  `base`.`opened_time`,
  `base`.`created_date`,
  `base`.`add_amount_sar`,
  `base`.`add_amount_usd`,
  CASE

      WHEN ( `coupon`.`num` IS NULL ) THEN
          0 ELSE 1
      END AS `have_over_seven_coupon` ,
  case when channel.open_attribution_channel_ad is null then 0 else channel.open_attribution_channel_ad end as channel_ad
FROM (
SELECT t1.member_id,
             t1.name,
             t1.english_name,
             t1.hs_no,
             t1.deposit_status,
             t1.kh_status,
             t1.opened_time,
             t1.created_date,
             sum(t1.add_amount_sar) AS add_amount_sar,
             sum(t1.add_amount_usd) AS add_amount_usd
      FROM (SELECT a.member_id,
                   a.name,
                   a.english_name,
                   a.hs_no,
                   CASE
                       WHEN b.member_id IS NOT NULL THEN 1
                       ELSE 0
                       END                     AS deposit_status,
                   CASE
                       WHEN a.status = 1 THEN 1
                       ELSE 0
                       END                     AS kh_status,
                   a.opened_time,
                   a.created_date,
                   ifnull(b.add_amount_sar, 0) AS add_amount_sar,
                   ifnull(b.add_amount_usd, 0) AS add_amount_usd
            FROM (SELECT member.id AS member_id,
                         member.created_date,
                         member.hs_no,
                         apply.name,
                         apply.english_name,
                         apply.status,
                         apply.opened_time
                  FROM sahm_ods.ods_hs_member_member AS member
                           LEFT OUTER JOIN
                       sahm_ods.ods_hs_cif_customer_base_info AS apply
                       ON
                           member.id = apply.member_id) a
                     LEFT JOIN (SELECT member_id,
                                       status,
                                       add_amount AS actual_amount,
                                       add_amount_sar,
                                       add_amount_usd,
                                       currency,
                                       fund_account,
                                       business_date
                                FROM sahm_dwd.dwd_sa_money_deposit_and_withdraw
                                WHERE status = 2
                                  AND binlog_type in (1, 3)) b
                               ON a.member_id = b.member_id) t1
      GROUP BY t1.member_id,
               t1.name,
               t1.english_name,
               t1.hs_no,
               t1.deposit_status,
               t1.kh_status,
               t1.opened_time,
               t1.created_date) base
LEFT  JOIN (
    SELECT
        count(*) AS `num`,
        `sahm_ods`.`ods_hs_coupon_member_coupon`.`member_id`
    FROM
        `sahm_ods`.`ods_hs_coupon_member_coupon`
    WHERE
        ( `sahm_ods`.`ods_hs_coupon_member_coupon`.`status` = 1 )
      AND (( datediff( `sahm_ods`.`ods_hs_coupon_member_coupon`.`end_time`, CURRENT_TIMESTAMP ())) >= 7 )
    GROUP BY
        `sahm_ods`.`ods_hs_coupon_member_coupon`.`member_id`
) coupon ON `base`.`member_id` = `coupon`.`member_id`
left join
  sahm_dim.view_dim_member_attribution_channel_rt channel
on
  base.member_id = channel.member_id