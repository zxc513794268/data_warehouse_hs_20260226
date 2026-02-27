CREATE VIEW IF NOT EXISTS sahm_ads.view_base_open_account_first_deposit_total(
    reg_date                comment     '注册日期',
    reg_num                 comment     '注册人数',
    enter_page_num          comment     '进入开户页面人数',
    enter_process_num       comment     '进入开户流程人数',
    open_submit_num         comment     '提交开户人数',
    open_success_num        comment     '开户审核通过人数',
    deposit_success_num     comment     '入金成功人数',
    sponsor_deposit_num     comment     '发起入金申请人数'
)
AS
WITH tmp AS
(
    SELECT  t.member_id
           ,t.reg_date
           ,t.open_date
           ,t.deposit_date
           ,t.deposit_balance
           ,t.status
           ,t1.enter_page_date
           ,t1.enter_process_date
           ,t1.open_submit_date
           ,t1.sponsor_deposit_date
    FROM sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df t
    LEFT JOIN
    (
        SELECT  member_id
               ,MIN(case WHEN event_type = 1 THEN occur_date else null end) AS enter_page_date
               ,MIN(case WHEN event_type = 4 THEN occur_date else null end) AS enter_process_date
               ,MIN(case WHEN event_type = 2 THEN occur_date else null end) AS open_submit_date
               ,MIN(case WHEN event_type = 3 THEN occur_date else null end) AS sponsor_deposit_date
        FROM sahm_ads.ads_sa_data_open_account_deposit_detail_df
        GROUP BY  member_id
    ) t1
    ON t.member_id = t1.member_id
    WHERE t.reg_date is not null
)
SELECT  a.reg_date                      AS reg_date
       ,a.reg_num                       AS reg_num
       ,IFNULL(b.enter_page_num,0)      AS enter_page_num
       ,IFNULL(c.enter_process_num,0)   AS enter_process_num
       ,IFNULL(d.open_submit_num,0)     AS open_submit_num
       ,IFNULL(e.open_success_num,0)    AS open_success_num
       ,IFNULL(g.deposit_success_num,0) AS deposit_num
       ,IFNULL(f.sponsor_deposit_num,0) AS sponsor_deposit_num
FROM
(
    SELECT  reg_date
           ,COUNT(distinct member_id) AS reg_num
    FROM tmp
    where reg_date<current_date
    GROUP BY  reg_date
) a
LEFT JOIN
(
    SELECT  reg_date
           ,COUNT(distinct member_id) AS enter_page_num
    FROM tmp
    WHERE enter_page_date<current_date
    GROUP BY  reg_date
) b
ON a.reg_date = b.reg_date
LEFT JOIN
(
    SELECT  reg_date
           ,COUNT(distinct member_id) AS enter_process_num
    FROM tmp
    WHERE enter_process_date<current_date
    GROUP BY  reg_date
) c
ON a.reg_date = c.reg_date
LEFT JOIN
(
    SELECT  reg_date
           ,COUNT(distinct member_id) AS open_submit_num
    FROM tmp
    WHERE open_submit_date<current_date
    GROUP BY  reg_date
) d
ON a.reg_date = d.reg_date
LEFT JOIN
(
    SELECT  reg_date
           ,COUNT(distinct member_id) AS open_success_num
    FROM tmp
    WHERE open_date<current_date
    GROUP BY  reg_date
) e
ON a.reg_date = e.reg_date
LEFT JOIN
(
    SELECT  reg_date
           ,COUNT(distinct member_id) AS sponsor_deposit_num
    FROM tmp
    WHERE sponsor_deposit_date<current_date or deposit_date<current_date
    GROUP BY  reg_date
) f
ON a.reg_date = f.reg_date
LEFT JOIN
(  -- 入金人数
    SELECT  reg_date
           ,COUNT(distinct member_id) AS deposit_success_num
    FROM tmp
    WHERE deposit_date<current_date
    GROUP BY  reg_date
) g
ON a.reg_date = g.reg_date