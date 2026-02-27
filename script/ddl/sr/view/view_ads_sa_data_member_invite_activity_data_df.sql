--@author:   junpeng.quan
--@time:     2024/4/11 20:17
--@version:  1.0.0
--@desc:     
--@modify:   

CREATE VIEW IF NOT EXISTS sahm_ads.view_ads_sa_data_member_invite_activity_data_df
(
	 init_date                          COMMENT  "数据日期"
    ,source_type                        COMMENT  "邀请方式"
    ,total_inviter_pnum                 COMMENT  "累计邀请人数"
    ,total_invited_reg_pnum             COMMENT  "累计邀请注册人数"
    ,total_invited_open_pnum            COMMENT  "累计邀请开户人数"
    ,total_invited_deposit_pnum         COMMENT  "累计邀请入金人数"
    ,total_invited_deposit_stand_pnum   COMMENT  "累计邀请入金达标人数"
    ,total_second_invited_pnum          COMMENT  "累计被邀成功邀请人数"
    ,total_invited_first_fission_rate   COMMENT  "累计裂变系数"
    ,total_invited_reg_rate             COMMENT  "累计邀请开户转化率"
    ,total_invited_deposit_rate         COMMENT  "累计邀请入金转化率"
    ,total_invited_deposit_stand_rate   COMMENT  "累计邀请入金达标转化率"
    ,total_invited_second_fission_rate  COMMENT  "累计二次裂变率"
    ,inviter_pnum                       COMMENT  "当日邀请人数"
    ,invited_reg_pnum                   COMMENT  "当日邀请注册人数"
    ,invited_open_pnum                  COMMENT  "当日邀请开户人数"
    ,invited_deposit_pnum               COMMENT  "当日邀请入金人数"
    ,invited_deposit_stand_pnum         COMMENT  "当日邀请入金达标人数"
    ,second_invited_pnum                COMMENT  "当日被邀成功邀请人数"
    ,invited_first_fission_rate         COMMENT  "当日裂变系数"
    ,invited_reg_rate                   COMMENT  "当日邀请开户转化率"
    ,invited_deposit_rate               COMMENT  "当日邀请入金转化率"
    ,invited_deposit_stand_rate         COMMENT  "当日邀请入金达标转化率"
    ,invited_second_fission_rate        COMMENT  "当日二次裂变率"
)
AS
SELECT  init_date
       ,source_type
       ,total_inviter_pnum
       ,total_invited_reg_pnum
       ,total_invited_open_pnum
       ,total_invited_deposit_pnum
       ,total_invited_deposit_stand_pnum
       ,total_second_invited_pnum
       ,total_invited_reg_pnum / total_inviter_pnum               AS total_invited_first_fission_rate
       ,total_invited_open_pnum / total_invited_reg_pnum          AS total_invited_reg_rate
       ,total_invited_deposit_pnum / total_invited_reg_pnum       AS total_invited_deposit_rate
       ,total_invited_deposit_stand_pnum / total_invited_reg_pnum AS total_invited_deposit_stand_rate
       ,total_second_invited_pnum / total_inviter_pnum            AS total_invited_second_fission_rate
       ,inviter_pnum
       ,invited_reg_pnum
       ,invited_open_pnum
       ,invited_deposit_pnum
       ,invited_deposit_stand_pnum
       ,second_invited_pnum
       ,invited_reg_pnum / inviter_pnum                           AS invited_first_fission_rate
       ,invited_open_pnum / invited_reg_pnum                      AS invited_reg_rate
       ,invited_deposit_pnum / invited_reg_pnum                   AS invited_deposit_rate
       ,invited_deposit_stand_pnum / invited_reg_pnum             AS invited_deposit_stand_rate
       ,second_invited_pnum / inviter_pnum                        AS invited_second_fission_rate
FROM
(
	SELECT  init_date
	       ,source_type
	       ,bitmap_COUNT(inviter_member_bm)                                                                                                               AS inviter_pnum
	       ,bitmap_COUNT(invited_reg_member_bm)                                                                                                           AS invited_reg_pnum
	       ,bitmap_COUNT(invited_open_member_bm)                                                                                                          AS invited_open_pnum
	       ,bitmap_COUNT(invited_deposit_member_bm)                                                                                                       AS invited_deposit_pnum
	       ,bitmap_COUNT(invited_deposit_stand_member_bm)                                                                                                 AS invited_deposit_stand_pnum
	       ,bitmap_COUNT(second_invited_member_bm)                                                                                                        AS second_invited_pnum
	       ,bitmap_union_COUNT(inviter_member_bm) over(partition by source_type ORDER BY  init_date rows BETWEEN unbounded preceding AND current row)    AS total_inviter_pnum
	       ,bitmap_union_COUNT(invited_reg_member_bm) over(partition by source_type ORDER BY init_date rows BETWEEN unbounded preceding AND current row) AS total_invited_reg_pnum
	       ,bitmap_union_COUNT(invited_open_member_bm) over(partition by source_type ORDER BY init_date rows BETWEEN unbounded preceding AND current row) AS total_invited_open_pnum
	       ,bitmap_union_COUNT(invited_deposit_member_bm) over(partition by source_type ORDER BY init_date rows BETWEEN unbounded preceding AND current row) AS total_invited_deposit_pnum
	       ,bitmap_union_COUNT(invited_deposit_stand_member_bm) over(partition by source_type ORDER BY init_date rows BETWEEN unbounded preceding AND current row) AS total_invited_deposit_stand_pnum
	       ,bitmap_union_COUNT(second_invited_member_bm) over(partition by source_type ORDER BY init_date rows BETWEEN unbounded preceding AND current row) AS total_second_invited_pnum
	FROM sahm_ads.view_ads_sa_data_member_invite_activity_data_base
) t1;