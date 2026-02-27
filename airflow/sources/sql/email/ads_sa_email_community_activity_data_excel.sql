select
    t3.tag as `用户群`,
        t3.groupcnt as `用户群人数`,
        count(distinct t5.memberId) as `帖子评论数大于等于10的人数`,
        count(distinct t5.id) as `评论数大于等于10的帖子数`
from
    (
        select
            memberId,
            _id as id,
            postedTime,
            commentCount,
            likeCount,
            COUNT(1) as cnt
        from hs_mongo_sns.snsStatus
        where
            status = 2
          and (parentId = 0 or parentId is null)
          and commentCount >= 10
          and to_date(postedTime) BETWEEN '2025-11-17' AND '2025-12-20'
        group by
            memberId,
            _id,
            postedTime,
            commentCount,
            likeCount
    )t5
        join
    (
        select
            tag,
            memberId,
            count(memberId) over(partition by tag) as groupcnt
        from
            (
                select
                    tag, memberId
                from
                    (
                        select
                            '历史曾发帖但10-13至11-11没发帖用户' as tag,
                            memberId
                        from hs_mongo_sns.snsStatus
                        where
                            memberId not in
                            (
                                select
                                    distinct memberId
                                from hs_mongo_sns.snsStatus
                                where
                                    to_date(postedTime) between '2025-10-13' and '2025-11-11'
                                  and status = 2
                                  and (parentId = 0 or parentId is null)
                            )
                          and  status = 2
                          and (parentId = 0 or parentId is null)
                          and to_date(postedTime) <'2025-10-13'
                        union all
                        select
                            '10-13至11-11低发帖用户' as tag,
                            memberId
                        from
                            (
                                select
                                    memberId,
                                    count(distinct _id) as cnt
                                from hs_mongo_sns.snsStatus
                                where
                                    to_date(postedTime) between '2025-10-13' and '2025-11-11'
                                  and status = 2
                                  and (parentId = 0 or parentId is null)
                                group by memberId
                            )t2
                        where
                            t2.cnt  <=7 and t2.cnt >=1
                        union all
                        select
                            '11-11之前已开户未发帖且10-13至11-11有登录' as tag,
                            t6.member_id as memberId
                        from
                            (
                                select
                                    distinct member_id
                                from sahm_dwd.view_dwd_userinfo_member_oper_log
                                where
                                    oper_type in (0,1,38)
                                  and to_date(created_date) between '2025-10-13' and '2025-11-11'
                                  and member_id not in
                                      (
                                          select
                                              distinct memberId
                                          from hs_mongo_sns.snsStatus
                                          where
                                              to_date(postedTime) < '2025-11-11'
                                            and status = 2
                                            and (parentId = 0 or parentId is null)
                                      )
                            )t6
                                join
                            (
                                select
                                    member_id
                                from sahm_dws.dws_sas_pub_user_first_data_df
                                where
                                    open_date is not null
                                  and open_date < '2025-11-11'
                            )t7
                            on t6.member_id = t7.member_id
                    )t
                group by tag, memberId
            ) tt
    )t3
    on t5.memberId = t3.memberId
group by tag, groupcnt