CREATE MATERIALIZED VIEW sahm_ads.view_ads_sa_data_member_coupon_detail_day_data_df
COMMENT "沙特data看板-卡卷分天数据"
DISTRIBUTED BY HASH(`init_date`)
REFRESH ASYNC START('2024-07-01 04:00:00') EVERY (interval 1 day)
AS
SELECT  init_date
       ,coupon_template_id
       ,coupon_template_name
       ,coupon_type
       ,mission_set_name
       ,stock_num
       ,issued_num
       ,activated_num
       ,activated_no_exchanged_num
       ,exchanged_num
       ,exchanged_num                                                                                                                           AS arrival_num
       ,activated_invalid_num
       ,invalid_no_activated_num
       ,activated_num / issued_num                                                                                                              AS activate_rate
       ,exchanged_num / activated_num                                                                                                           AS exchange_rate
       ,exchanged_num / activated_num                                                                                                           AS arrival_rate
       ,exchanged_num / activated_num                                                                                                           AS write_off_rate
       ,SUM(issued_num) over(PARTITION BY coupon_template_id ORDER BY  init_date rows BETWEEN unbounded preceding AND current row)              AS total_issued_num
       ,SUM(activated_num) over(PARTITION BY coupon_template_id ORDER BY init_date rows BETWEEN unbounded preceding AND current row)            AS total_activated_num
       ,activated_no_exchanged_num                                                                                                              AS total_activated_no_exchanged_num
       ,SUM(exchanged_num) over(PARTITION BY coupon_template_id ORDER BY init_date rows BETWEEN unbounded preceding AND current row)            AS total_exchanged_num
       ,SUM(exchanged_num) over(PARTITION BY coupon_template_id ORDER BY init_date rows BETWEEN unbounded preceding AND current row)            AS total_arrival_num
       ,SUM(activated_invalid_num) over(PARTITION BY coupon_template_id ORDER BY init_date rows BETWEEN unbounded preceding AND current row)    AS total_activated_invalid_num
       ,SUM(invalid_no_activated_num) over(PARTITION BY coupon_template_id ORDER BY init_date rows BETWEEN unbounded preceding AND current row) AS total_invalid_no_activated_num
FROM
(
	SELECT  coalesce(t.init_date,e.init_date)                       AS init_date
	       ,coalesce(t.coupon_template_id,e.coupon_template_id)     AS coupon_template_id
	       ,coalesce(t.coupon_template_name,e.coupon_template_name) AS coupon_template_name
	       ,coalesce(t.coupon_type,e.coupon_type)                   AS coupon_type
	       ,coalesce(t.mission_set_name,e.mission_set_name)         AS mission_set_name
	       ,coalesce(t.stock_num,e.stock_num)                       AS stock_num
	       ,t.issued_num
	       ,t.activated_num
	       ,t.exchanged_num
	       ,t.activated_invalid_num
	       ,t.invalid_no_activated_num
	       ,e.activated_no_exchanged_num
	FROM
	(
		SELECT  init_date
		       ,coupon_template_id
		       ,coupon_template_name
		       ,coupon_type
		       ,mission_set_name
		       ,stock_num
		       ,SUM(if(data_type = 1,1,0)) AS issued_num
		       ,SUM(if(data_type = 2,1,0)) AS activated_num
		       ,SUM(if(data_type = 3,1,0)) AS exchanged_num
		       ,SUM(if(data_type = 4,1,0)) AS activated_invalid_num
		       ,SUM(if(data_type = 5,1,0)) AS invalid_no_activated_num
		FROM sahm_ads.view_ads_sa_data_member_coupon_base_day_data_df
		GROUP BY  init_date
		         ,coupon_template_id
		         ,coupon_template_name
		         ,coupon_type
		         ,mission_set_name
		         ,stock_num
	) t
	FULL JOIN
	(
		SELECT  b.trade_date AS init_date
		       ,a.coupon_template_name
		       ,a.coupon_type
		       ,a.mission_set_name
		       ,a.stock_num
		       ,a.coupon_template_id
		       ,COUNT(1)     AS activated_no_exchanged_num
		FROM
		(
			SELECT  id
			       ,coupon_template_name
			       ,coupon_type
			       ,mission_set_name
			       ,stock_num
			       ,coupon_template_id
			       ,activated_time
			       ,exchanged_time
			FROM sahm_ads.ads_sa_data_member_coupon_detail_df
			WHERE (substr(activated_time, 1, 10) <> substr(exchanged_time, 1, 10) or exchanged_time is null)
        ) a
		INNER JOIN
		(
			SELECT  trade_date
			FROM sahm_dim.dim_sa_pub_trade_date_df dsptdd
			WHERE trade_date <= current_date()
		) b
		ON b.trade_date BETWEEN a.date_format(activated_time, '%Y-%m-%d') AND if(exchanged_time is not null, date_format(date_sub(exchanged_time, 1), '%Y-%m-%d'), date_format(date_sub(current_date(), 1), '%Y-%m-%d'))
		GROUP BY  b.trade_date
		         ,a.coupon_template_name
		         ,a.coupon_type
		         ,a.mission_set_name
		         ,a.stock_num
		         ,a.coupon_template_id
	) e
	ON t.init_date = e.init_date AND t.coupon_template_id = e.coupon_template_id
) t;