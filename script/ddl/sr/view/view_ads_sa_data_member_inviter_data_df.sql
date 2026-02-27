CREATE VIEW IF NOT EXISTS sahm_ads.view_ads_sa_data_member_inviter_data_df
(
	 init_date                          COMMENT  "数据日期"
    ,uid                                COMMENT  "uid"
    ,reg_attribution_channel_name       COMMENT  "归因渠道-注册"
    ,open_attribution_channel_name      COMMENT  "归因渠道-开户"
    ,deposit_attribution_channel_name   COMMENT  "归因渠道-入金"
    ,total_invited_reg_pnum             COMMENT  "累计邀请注册人数"
    ,total_invited_open_pnum            COMMENT  "累计邀请开户人数"
	,total_invited_deposit_pnum         COMMENT  "累计邀请入金人数"
	,total_invited_deposit_stand_pnum   COMMENT  "累计邀请入金达标人数"
	,total_second_invited_pnum          COMMENT  "累计二次邀请人数"
)
AS
WITH second_invited_data AS
(
	SELECT  b.init_date
	       ,b.source_type
	       ,a.member_id
	       ,bitmap_agg(b.member_id) AS invited_member_bm
	FROM
	(
		SELECT  member_id
		       ,MIN(init_date) AS init_date
		FROM sahm_ads.ads_sa_data_member_invited_activity_data_df
		GROUP BY  member_id
	) a
	INNER JOIN
	(
		SELECT  inviter_member_id
		       ,init_date
		       ,source_type
		       ,member_id
		FROM sahm_ads.ads_sa_data_member_invited_activity_data_df
	) b
	ON a.member_id = b.inviter_member_id AND a.init_date <= b.init_date
	GROUP BY  b.init_date
	         ,b.source_type
	         ,a.member_id
)
SELECT  init_date
       ,inviter_member_id AS uid
       ,reg_attribution_channel_name
       ,open_attribution_channel_name
       ,deposit_attribution_channel_name
       ,bitmap_union_COUNT(invited_reg_member_bm) over(PARTITION BY inviter_member_id ORDER BY  init_date rows BETWEEN unbounded preceding AND current row) AS total_invited_reg_pnum
       ,bitmap_union_COUNT(invited_open_member_bm) over(PARTITION BY inviter_member_id ORDER BY init_date rows BETWEEN unbounded preceding AND current row) AS total_invited_open_pnum
       ,bitmap_union_COUNT(invited_deposit_member_bm) over(PARTITION BY inviter_member_id ORDER BY init_date rows BETWEEN unbounded preceding AND current row) AS total_invited_deposit_pnum
       ,bitmap_union_COUNT(invited_deposit_stand_member_bm) over(PARTITION BY inviter_member_id ORDER BY init_date rows BETWEEN unbounded preceding AND current row) AS total_invited_deposit_stand_pnum
       ,bitmap_union_COUNT(second_invited_member_bm) over(PARTITION BY inviter_member_id ORDER BY init_date rows BETWEEN unbounded preceding AND current row) AS total_second_invited_pnum
FROM
(
	SELECT  a.init_date
	       ,a.inviter_member_id
	       ,b.reg_attribution_channel_name
	       ,b.open_attribution_channel_name
	       ,b.deposit_attribution_channel_name
	       ,bitmap_agg(if(invited_node = 1,a.member_id,null)) AS invited_reg_member_bm
	       ,bitmap_agg(if(invited_node = 2,a.member_id,null)) AS invited_open_member_bm
	       ,bitmap_agg(if(invited_node = 3,a.member_id,null)) AS invited_deposit_member_bm
	       ,bitmap_agg(if(invited_node = 4,a.member_id,null)) AS invited_deposit_stand_member_bm
	       ,bitmap_union(a.invited_member_bm)                 AS second_invited_member_bm
	FROM
	(
		SELECT  coalesce(t1.init_date,t2.init_date)     AS init_date
		       ,coalesce(t1.source_type,t2.source_type) AS source_type
		       ,coalesce(t1.member_id,t2.member_id)     AS member_id
		       ,t1.inviter_member_id
		       ,t1.invited_node
		       ,t2.invited_member_bm
		FROM sahm_ads.ads_sa_data_member_invited_activity_data_df t1
		FULL JOIN second_invited_data t2
		ON t1.init_date = t2.init_date AND t1.member_id = t2.member_id
	) a
	LEFT JOIN sahm_ads.view_ads_sa_data_client_attribution_channel_channel_df b
	ON a.inviter_member_id = b.member_id
	GROUP BY  a.init_date
	         ,a.inviter_member_id
	         ,b.reg_attribution_channel_name
	         ,b.open_attribution_channel_name
	         ,b.deposit_attribution_channel_name
) t;