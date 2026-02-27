--@author:   junpeng.quan
--@time:     2024/4/15 15:05
--@version:  1.0.0
--@desc:     邀请活动看板基础数据
--@modify:   

CREATE VIEW IF NOT EXISTS sahm_ads.view_ads_sa_data_member_invite_activity_data_base
(
	 init_date                          COMMENT  "数据日期"
    ,source_type                        COMMENT  "邀请方式"
    ,inviter_member_bm                  COMMENT  "当日邀请人数bitmap"
    ,invited_reg_member_bm              COMMENT  "当日邀请注册人数bitmap"
    ,invited_open_member_bm             COMMENT  "当日邀请开户人数bitmap"
    ,invited_deposit_member_bm          COMMENT  "当日邀请入金人数bitmap"
    ,invited_deposit_stand_member_bm    COMMENT  "当日邀请入金达标人数bitmap"
    ,second_invited_member_bm           COMMENT  "当日被邀成功邀请人数bitmap"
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
SELECT  a.init_date
       ,a.source_type
       ,bitmap_agg(a.inviter_member_id)                                                            AS inviter_member_bm
       ,bitmap_agg(if(a.invited_node = 1,a.member_id,null))                                        AS invited_reg_member_bm
       ,bitmap_agg(if(a.invited_node = 2,a.member_id,null))                                        AS invited_open_member_bm
       ,bitmap_agg(if(a.invited_node = 3,a.member_id,null))                                        AS invited_deposit_member_bm
       ,bitmap_agg(if(a.invited_node = 4,a.member_id,null))                                        AS invited_deposit_stand_member_bm
       ,bitmap_union(if(bitmap_COUNT(second_invited_member_bm) > 0,second_invited_member_bm,null)) AS second_invited_member_bm
FROM
( -- 关联获取邀请成功的用户再次邀请其它用户的数据
	SELECT  coalesce(a.init_date,b.init_date)     AS init_date
	       ,coalesce(a.source_type,b.source_type) AS source_type
	       ,coalesce(a.member_id,b.member_id)     AS member_id
	       ,a.inviter_member_id
	       ,a.invited_node
	       ,b.invited_member_bm second_invited_member_bm
	FROM sahm_ads.ads_sa_data_member_invited_activity_data_df a
	FULL JOIN second_invited_data b
	ON a.init_date = b.init_date AND a.member_id = b.member_id
) a
GROUP BY  a.init_date
         ,a.source_type;