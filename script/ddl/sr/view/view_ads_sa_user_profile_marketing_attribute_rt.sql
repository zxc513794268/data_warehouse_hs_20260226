/*
@author:   junpeng.quan
@time:     2025/09/30 11:45
@version:  1.0.0
@desc:     沙特画像-营销主题实时标签
@source:
ods_hs_member_member
ods_hs_activity_mission_member_mission_log
*/

DROP VIEW IF EXISTS sahm_ads.view_ads_sa_user_profile_marketing_attribute_rt;

CREATE VIEW sahm_ads.view_ads_sa_user_profile_marketing_attribute_rt
            (
             member_id COMMENT "用户id",
             joined_missionid_list COMMENT "已参加的任务集id列表,格式： (1),(2)",
             has_achieved_missionid_list COMMENT "已达标的任务集id列表,格式： (1),(2)",
             hasnt_achieved_missionid_list COMMENT "未达标的任务集id列表,格式： (1),(2)"
                )
AS
SELECT m.id                                                                AS member_id
     , IF(mml.joined_missionid_list = '', NULL, mml.joined_missionid_list) AS joined_missionid_list
     , IF(mml.has_achieved_missionid_list = '', NULL,
          mml.has_achieved_missionid_list)                                 AS has_achieved_missionid_list
     , IF(mml.hasnt_achieved_missionid_list = '', NULL,
          mml.hasnt_achieved_missionid_list)                               AS hasnt_achieved_missionid_list
FROM (
         SELECT id
         FROM sahm_ods.ods_hs_member_member
         WHERE status <> 0 -- 排除无效用户
     ) m
LEFT JOIN (
              -- 用户任务流水日志
              SELECT member_id
                   , ARRAY_JOIN(array_map(ARRAY_SORT(ARRAY_DISTINCT(array_agg(mission_set_id))),
                                          x -> CONCAT('(', x, ')')), ',') AS joined_missionid_list         -- 用户参与的任务集id列表
                   , ARRAY_JOIN(
                      array_map(ARRAY_SORT(ARRAY_DISTINCT(array_agg(IF(qualified = 1, mission_set_id, NULL)))),
                                x -> CONCAT('(', x, ')')), ',')           AS has_achieved_missionid_list   -- 已达标任务集id列表
                   , ARRAY_JOIN(array_map(
                                        ARRAY_SORT(ARRAY_DISTINCT(array_agg(IF(qualified <> 1, mission_set_id, NULL)))),
                                        x -> CONCAT('(', x, ')')), ',')   AS hasnt_achieved_missionid_list -- 未达标任务集id列表
              FROM sahm_ods.ods_hs_activity_mission_member_mission_log
              WHERE achievable <> 0 -- 排除掉不可完成
              GROUP BY member_id
          ) mml
ON m.id = mml.member_id;


# 更新画像配置表
INSERT INTO hs_portrait.portrait_load_hive_table ( hive_db
                                                 , hive_table
                                                 , table_type
                                                 , created_date
                                                 , updated_date
                                                 , created_by
                                                 , updated_by)
VALUES ( 'sahm_ads'
       , 'view_ads_sa_user_profile_marketing_attribute_rt'
       , 2
       , CURRENT_TIMESTAMP()
       , CURRENT_TIMESTAMP()
       , 'junpeng.quan'
       , 'junpeng.quan');
