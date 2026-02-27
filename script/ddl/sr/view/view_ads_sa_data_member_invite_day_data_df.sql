CREATE VIEW IF NOT EXISTS sahm_ads.view_ads_sa_data_member_invite_day_data_df
(
	 init_date                          COMMENT  "数据日期"
    ,total_inviter_pnum                 COMMENT  "累计邀请人数"
    ,total_invited_reg_pnum             COMMENT  "累计邀请注册人数"
    ,total_invited_open_pnum            COMMENT  "累计邀请开户人数"
    ,total_invited_deposit_pnum         COMMENT  "累计邀请入金人数"
    ,total_invited_deposit_stand_pnum   COMMENT  "累计邀请入金达标人数"
    ,inviter_pnum                       COMMENT  "当日邀请人数"
    ,invited_reg_pnum                   COMMENT  "当日邀请注册人数"
    ,invited_open_pnum                  COMMENT  "当日邀请开户人数"
    ,invited_deposit_pnum               COMMENT  "当日邀请入金人数"
    ,invited_deposit_stand_pnum         COMMENT  "当日邀请入金达标人数"
)
AS
SELECT  init_date
       ,total_inviter_pnum
       ,total_invited_reg_pnum
       ,total_invited_open_pnum
       ,total_invited_deposit_pnum
       ,total_invited_deposit_stand_pnum
       ,inviter_pnum
       ,invited_reg_pnum
       ,invited_open_pnum
       ,invited_deposit_pnum
       ,invited_deposit_stand_pnum
FROM
(
	SELECT  init_date
	       ,bitmap_COUNT(inviter_member_bm)                                                                                               AS inviter_pnum
	       ,bitmap_COUNT(invited_reg_member_bm)                                                                                           AS invited_reg_pnum
	       ,bitmap_COUNT(invited_open_member_bm)                                                                                          AS invited_open_pnum
	       ,bitmap_COUNT(invited_deposit_member_bm)                                                                                       AS invited_deposit_pnum
	       ,bitmap_COUNT(invited_deposit_stand_member_bm)                                                                                 AS invited_deposit_stand_pnum
	       ,bitmap_union_COUNT(inviter_member_bm) over(ORDER BY  init_date rows BETWEEN unbounded preceding AND current row)              AS total_inviter_pnum
	       ,bitmap_union_COUNT(invited_reg_member_bm) over(ORDER BY init_date rows BETWEEN unbounded preceding AND current row)           AS total_invited_reg_pnum
	       ,bitmap_union_COUNT(invited_open_member_bm) over(ORDER BY init_date rows BETWEEN unbounded preceding AND current row)          AS total_invited_open_pnum
	       ,bitmap_union_COUNT(invited_deposit_member_bm) over(ORDER BY init_date rows BETWEEN unbounded preceding AND current row)       AS total_invited_deposit_pnum
	       ,bitmap_union_COUNT(invited_deposit_stand_member_bm) over(ORDER BY init_date rows BETWEEN unbounded preceding AND current row) AS total_invited_deposit_stand_pnum
	FROM
	(
		SELECT  a.trade_date                      AS init_date
		       ,b.inviter_member_bm
		       ,b.invited_reg_member_bm
		       ,b.invited_open_member_bm
		       ,b.invited_deposit_member_bm
		       ,b.invited_deposit_stand_member_bm
		FROM
		(
			SELECT  trade_date
			FROM sahm_dim.dim_sa_pub_trade_date_df
			WHERE trade_date <= current_date()
		) a
		LEFT JOIN
		(
			SELECT  init_date
			       ,bitmap_union(inviter_member_bm)               AS inviter_member_bm
			       ,bitmap_union(invited_reg_member_bm)           AS invited_reg_member_bm
			       ,bitmap_union(invited_open_member_bm)          AS invited_open_member_bm
			       ,bitmap_union(invited_deposit_member_bm)       AS invited_deposit_member_bm
			       ,bitmap_union(invited_deposit_stand_member_bm) AS invited_deposit_stand_member_bm
			FROM sahm_ads.view_ads_sa_data_member_invite_activity_data_base
			GROUP BY  init_date
		) b
		ON a.trade_date = b.init_date
	) t
) t1;