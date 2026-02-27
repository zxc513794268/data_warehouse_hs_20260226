CREATE VIEW `view_dim_member_attribution_channel_rt` ( `member_id`, `open_attribution_channel`, `open_attribution_channel_name`, `deposit_attribution_channel`, `deposit_attribution_channel_name`, `reg_attribution_channel`, `reg_attribution_channel_name`, `sa_open_attribution_channel`, `sa_open_attribution_channel_name`, `us_open_attribution_channel`, `us_open_attribution_channel_name`, `open_attribution_channel_ad` )
AS
SELECT
    `t1`.`member_id`,
    max(IF( `t1`.`node_type` = 3, `t1`.`channel_id`, NULL )) AS `open_attribution_channel`,
    max(IF( `t1`.`node_type` = 3, `t1`.`channel_name`, NULL )) AS `open_attribution_channel_name`,
    max(IF( `t1`.`node_type` = 4, `t1`.`channel_id`, NULL )) AS `deposit_attribution_channel`,
    max(IF( `t1`.`node_type` = 4, `t1`.`channel_name`, NULL )) AS `deposit_attribution_channel_name`,
    max(IF( `t1`.`node_type` = 1, `t1`.`channel_id`, NULL )) AS `reg_attribution_channel`,
    max(IF( `t1`.`node_type` = 1, `t1`.`channel_name`, NULL )) AS `reg_attribution_channel_name`,
    max(IF( `t1`.`node_type` = 31, `t1`.`channel_id`, NULL )) AS `sa_open_attribution_channel`,
    max(IF( `t1`.`node_type` = 31, `t1`.`channel_name`, NULL )) AS `sa_open_attribution_channel_name`,
    max(IF( `t1`.`node_type` = 32, `t1`.`channel_id`, NULL )) AS `us_open_attribution_channel`,
    max(IF( `t1`.`node_type` = 32, `t1`.`channel_name`, NULL )) AS `us_open_attribution_channel_name`,
    max(IF( `t1`.`node_type` = 3, `t1`.`channel_ad`, NULL )) AS `open_attribution_channel_ad`
FROM
    (
        SELECT
            `sahm_ods`.`mem`.`member_id`,
            `sahm_ods`.`mem`.`node_type`,
            `sahm_ods`.`mem`.`channel_id`,
            `sahm_ods`.`mem`.`channel_ad`,
            `nm`.`channel_name`
        FROM
            `sahm_ods`.`ods_hs_userinfo_member_attribution_node` AS `mem`
                LEFT OUTER JOIN ( SELECT `sahm_dim`.`view_dim_sa_pub_market_channel_rt`.`sell_channel`, `sahm_dim`.`view_dim_sa_pub_market_channel_rt`.`channel_name` FROM `sahm_dim`.`view_dim_sa_pub_market_channel_rt` ) nm ON `sahm_ods`.`mem`.`channel_id` = `nm`.`sell_channel`
        WHERE
            `sahm_ods`.`mem`.`deleted` = 0
    ) t1
GROUP BY
    `t1`.`member_id`;