CREATE VIEW sahm_ads.view_ads_sa_data_member_coupon_type_day_data_df
(
	 `init_date`                       COMMENT    '日期'
	,`coupon_type`                     COMMENT    '卡券类型 [1:佣金折扣卡 2:行情卡 3: 股票卡](coupon_template表 type)'
	,`issued_num`                      COMMENT    '发放张数'
	,`activated_num`                   COMMENT    '激活数量'
	,`activated_no_exchanged_num`      COMMENT    '激活未兑换数量'
	,`exchanged_num`                   COMMENT    '激活已兑换账户上'
	,`arrival_num`                     COMMENT    '使用张数'
	,`activated_invalid_num`           COMMENT    '激活后失效张数'
	,`invalid_no_activated_num`        COMMENT    '激活前失效张数'
	,`activate_rate`                   COMMENT    '激活率'
	,`exchange_rate`                   COMMENT    '激活兑换率'
	,`arrival_rate`                    COMMENT    '使用率'
	,`write_off_rate`                  COMMENT    '核销率'
	,`total_issued_num`                COMMENT    '发放张数'
	,`total_activated_num`             COMMENT    '激活数量'
	,`total_activated_no_exchanged_num`COMMENT    '累计激活未兑换数量'
	,`total_exchanged_num`             COMMENT    '累计激活已兑换账户上'
	,`total_arrival_num`               COMMENT    '累计使用张数'
	,`total_activated_invalid_num`     COMMENT    '累计激活后失效张数'
	,`total_invalid_no_activated_num`  COMMENT    '累计激活前失效张数'
)
AS
SELECT  init_date
       ,coupon_type
       ,SUM(issued_num)                         AS issued_num
       ,SUM(activated_num)                      AS activated_num
       ,SUM(activated_no_exchanged_num)         AS activated_no_exchanged_num
       ,SUM(exchanged_num)                      AS exchanged_num
       ,SUM(arrival_num)                        AS arrival_num
       ,SUM(activated_invalid_num)              AS activated_invalid_num
       ,SUM(invalid_no_activated_num)           AS invalid_no_activated_num
       ,SUM(activated_num) / SUM(issued_num)    AS activate_rate
       ,SUM(exchanged_num) / SUM(activated_num) AS exchange_rate
       ,SUM(exchanged_num) / SUM(activated_num) AS arrival_rate
       ,SUM(exchanged_num) / SUM(activated_num) AS write_off_rate
       ,SUM(total_issued_num)                   AS total_issued_num
       ,SUM(total_activated_num)                AS total_activated_num
       ,SUM(total_activated_no_exchanged_num)   AS total_activated_no_exchanged_num
       ,SUM(total_exchanged_num)                AS total_exchanged_num
       ,SUM(total_arrival_num)                  AS total_arrival_num
       ,SUM(total_activated_invalid_num)        AS total_activated_invalid_num
       ,SUM(total_invalid_no_activated_num)     AS total_invalid_no_activated_num
FROM sahm_ads.view_ads_sa_data_member_coupon_detail_day_data_df
GROUP BY  init_date
         ,coupon_type