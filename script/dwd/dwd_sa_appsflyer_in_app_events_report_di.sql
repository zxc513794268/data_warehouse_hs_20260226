SET ods_partition=IF('${sync_type}' = 'init', '1970-01-01', '${execution_date}');
INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_appsflyer_in_app_events_report_di PARTITION (ds)
SELECT
    attributed_touch_type        -- UA（用户获取）互动类型：可能值包括click（点击）、impression（展示）、pre-installed（预装），表示用户与广告的首次互动形式
     ,attributed_touch_time        -- 用户获取互动时间：AF记录到的广告首次互动时间（格式通常为yyyy-MM-dd HH:mm:ss）
     ,install_time                 -- UA激活时间：应用首次被激活打开的时间（用户完成安装后的首次启动时间）
     ,event_time                   -- 事件发生时间：应用内事件触发的精确时间（格式通常为yyyy-MM-dd HH:mm:ss）
     ,event_name                   -- 事件类型：由应用SDK上报的归因事件或应用内事件名称（如"purchase"购买、"registration"注册等）
     ,event_value                  -- 事件详情：SDK上报的事件详细内容（需注意长度限制，超过1000字符会被截断）
     ,event_revenue                -- 事件收入金额：以事件上报货币为单位的收入数值（如39.99）
     ,event_revenue_currency       -- 事件收入货币代码：符合ISO-4217标准的三位字母代码（如USD、SAR）
     ,event_revenue_usd            -- 事件收入（美元换算）：统一换算为美元的收入金额（用于跨货币维度统计）
     ,event_source                 -- 事件来源：SDK（客户端上报）或S2S（服务器端回调）
     ,is_receipt_validated         -- 收据验证状态：SDK配置收据验证时返回true/false，未配置则为空（用于验证IAP交易真实性）
     ,partner                      -- 广告合作伙伴：代理商或PMD（广告技术服务商）名称（如Google Ads、Meta Ads）
     ,media_source                 -- 媒体渠道：最终归因的广告平台或"restricted"（受限渠道，因隐私政策无法获取）
     ,channel                      -- 流量入口：媒体渠道的细分流量来源（如Google的YouTube、Meta的Instagram）
     ,keywords                     -- 搜索关键词：用户在广告平台搜索时使用的关键词（由广告平台上报）
     ,campaign                     -- 广告系列名称：广告主在广告平台创建的推广系列名称（如"Summer_Sale_2025"）
     ,campaign_id                  -- 广告系列ID：广告平台中广告系列的唯一标识符（用于精准匹配后台数据）
     ,adset                        -- 广告组名称：广告系列下的细分单元（由多个广告素材组成，如"Mobile_Users"）
     ,adset_id                     -- 广告组ID：广告平台中广告组的唯一标识符
     ,ad                           -- 广告名称：广告组内具体广告素材的名称（如"Banner_Ad_01"）
     ,ad_id                        -- 广告ID：广告平台中广告素材的唯一标识符
     ,ad_type                      -- 广告类型：广告展示形式（如banner横幅、interstitial插屏、video视频）
     ,site_id                      -- 子渠道ID：媒体渠道下的细分推广位ID（用于追踪不同投放位置效果）
     ,sub_site_id                  -- 次级子渠道ID：更细粒度的推广位ID（用于多层级渠道追踪）
     ,sub_param_1                  -- 自定义参数1：广告主自定义的跟踪参数（用于传递业务相关信息，如活动ID、用户分组）
     ,sub_param_2                  -- 自定义参数2：同sub_param_1，支持扩展更多业务信息
     ,sub_param_3                  -- 自定义参数3：同sub_param_1，支持扩展更多业务信息
     ,sub_param_4                  -- 自定义参数4：同sub_param_1，支持扩展更多业务信息
     ,sub_param_5                  -- 自定义参数5：同sub_param_1，支持扩展更多业务信息
     ,cost_model                   -- 成本模型：通过归因链接上报的成本类型（如CPC点击成本、CPI安装成本），当前统一按CPI计算
     ,cost_value                   -- 成本金额：对应成本模型的货币金额（最多保留4位小数，如320.5095）
     ,cost_currency                -- 成本货币代码：符合ISO-4217标准的三位字母代码（默认USD）
     ,contributor_1_partner        -- 辅助归因1-合作伙伴：首次非最终互动的广告合作伙伴（用于多触点归因分析）
     ,contributor_1_media_source   -- 辅助归因1-媒体渠道：首次非最终互动的媒体渠道
     ,contributor_1_campaign       -- 辅助归因1-广告系列：首次非最终互动的广告系列名称
     ,contributor_1_touch_type     -- 辅助归因1-互动类型：首次非最终互动的形式（click/impression等）
     ,contributor_1_touch_time     -- 辅助归因1-互动时间：首次非最终互动的时间
     ,contributor_2_partner        -- 辅助归因2-合作伙伴：第二次非最终互动的广告合作伙伴
     ,contributor_2_media_source   -- 辅助归因2-媒体渠道：第二次非最终互动的媒体渠道
     ,contributor_2_campaign       -- 辅助归因2-广告系列：第二次非最终互动的广告系列名称
     ,contributor_2_touch_type     -- 辅助归因2-互动类型：第二次非最终互动的形式
     ,contributor_2_touch_time     -- 辅助归因2-互动时间：第二次非最终互动的时间
     ,contributor_3_partner        -- 辅助归因3-合作伙伴：第三次非最终互动的广告合作伙伴
     ,contributor_3_media_source   -- 辅助归因3-媒体渠道：第三次非最终互动的媒体渠道
     ,contributor_3_campaign       -- 辅助归因3-广告系列：第三次非最终互动的广告系列名称
     ,contributor_3_touch_type     -- 辅助归因3-互动类型：第三次非最终互动的形式
     ,contributor_3_touch_time     -- 辅助归因3-互动时间：第三次非最终互动的时间
     ,region                       -- 设备区域：根据SDK上报的IP地址判断的大洲/大区域（如"Middle East"）
     --,country_code                 -- 国家代码：ISO 3166-1 alpha-2国家代码（如SA沙特、US美国）
     , (case when upper(t1.country_code) = 'UK' then 'GBR' else nvl(t2.alpha3_code,t1.country_code) end) as country_code
     ,state                        -- 州/省：根据IP地址判断的二级行政区域（如"Riyadh Province"）
     ,city                         -- 城市：根据IP地址判断的具体城市名称（如"Riyadh"）
     ,postal_code                  -- 邮政编码：根据IP地址判断的邮编信息
     ,dma                          -- 指定市场区域：Nielsen定义的媒体市场区域（用于广告投放分析）
     ,ip                           -- 设备IP地址：IPv4或IPv6地址（可选择掩码处理保护隐私）
     ,wifi                         -- 网络类型：true（Wi-Fi连接）或false（移动数据连接）
     ,operator                     -- 移动运营商：根据SIM卡MCC/MNC识别的运营商名称（如STC、Zain）
     ,carrier                      -- 运营商（系统级）：安卓系统通过getSimCarrierIdName()获取的运营商名称
     ,language                     -- 设备语言：操作系统语言环境（格式ll-DD，如ar-SA阿拉伯语-沙特）
     ,appsflyer_id                 -- AF用户ID：SDK生成的设备唯一标识符（用于跨事件归因和LTV分析）
     ,advertising_id               -- 安卓广告ID（GAID）：用户可重置的广告标识符（用于广告追踪）
     ,idfa                         -- iOS广告ID：用户可重置的广告标识符（不可用时显示为0）
     ,android_id                   -- 安卓设备ID：不可重置的设备硬件标识符（用于长期用户追踪）
     ,customer_user_id             -- 客户用户ID：广告主自定义的用户标识符（如会员ID、手机号）
     ,imei                         -- 国际移动设备识别码：手机设备唯一标识符（不可重置）
     ,idfv                         -- iOS应用开发者ID：同一开发者下应用共享的设备标识符
     ,platform                     -- 设备平台：iOS、Android或Windows Mobile
     ,device_type                  -- 设备类型：商业型号名称（如"iPhone 15 Pro"、"Samsung Galaxy S24"）
     ,os_version                   -- 操作系统版本：设备当前运行的OS版本（如"iOS 17.3"、"Android 14"）
     ,app_version                  -- 应用版本：广告主设置的应用版本号（如"2.3.5"）
     ,sdk_version                  -- AF SDK版本：应用集成的SDK版本（如"6.15.2"）
     ,app_id                       -- AF应用ID：AF后台分配的应用唯一标识符（如"1593567296"）
     ,app_name                     -- 应用名称：广告主设置的应用名称（如"Saudi E-Commerce App"）
     ,bundle_id                    -- iOS应用包ID：Apple定义的应用Bundle Identifier（如"com.example.saapp"）
     ,is_retargeting               -- 重定向标记：是否为重新定位广告（UA场景下固定为False）
     ,retargeting_conversion_type  -- 重定向转化类型：UA场景下表示"卸载重装"（用户重新安装已卸载应用）
     ,attribution_lookback         -- 归因窗口：广告互动到转化的有效时间范围（如"28d"表示28天窗口）
     ,reengagement_window          -- 再互动窗口：用户沉默后重新互动的有效时间范围
     ,is_primary_attribution       -- 主归因标记：是否为最终归因路径（UA场景下固定为True）
     ,user_agent                   -- 用户代理：HTTP请求中的User-Agent字符串（用于识别浏览器/设备信息）
     ,http_referrer                -- 跳转来源：访问AF点击链接前的网页地址（用于追踪流量来源）
     ,original_url                 -- 原始链接：用户点击的原始广告URL（品牌链接时显示品牌URL）
     ,blocked_reason_rule          -- 阻止规则：数据被阻止的具体规则名称（如"无效IP"）
     ,store_reinstall              -- 商店重装标记：是否为通过应用商店重新安装（如True表示从应用商店重新下载）
     ,impressions                  -- 展示次数：广告被展示的次数（用于衡量广告曝光量）
     ,contributor3_match_type      -- 辅助归因3匹配类型：第三次互动与转化的匹配方式（如"click"）
     ,custom_dimension             -- 自定义维度：广告主自定义的分析维度（如"用户层级"）
     ,conversion_type              -- 转化类型：事件对应的转化类型（如"首次转化"、"后续转化"）
     ,gp_click_time                -- Google Play点击时间：用户点击Google Play广告的时间（仅Android）
     ,match_type                   -- 匹配类型：广告互动与转化的匹配方式（如"点击归因"、"展示归因"）
     ,mediation_network            -- 广告中介网络：用于展示广告的中介平台（如AdMob、Unity Ads）
     ,oaid                         -- 安卓开放匿名ID：替代GAID的匿名标识符（用于隐私合规场景）
     ,deeplink_url                 -- 深度链接：引导用户进入应用内特定页面的URL（如"saapp://product/123"）
     ,blocked_reason               -- 阻止原因：数据被阻止的具体原因（如"无效设备ID"）
     ,blocked_sub_reason           -- 次级阻止原因：数据被阻止的更细粒度原因（如"IDFA为空"）
     ,gp_broadcast_referrer        -- Google Play广播来源：Android广播接收的安装来源信息
     ,gp_install_begin             -- Google Play安装开始时间：用户启动应用商店安装的时间（仅Android）
     ,campaign_type                -- 广告系列类型：广告的目标类型（如"获取新用户"、"促进转化"）
     ,custom_data                  -- 自定义数据：广告主上报的额外自定义数据（JSON格式）
     ,rejected_reason              -- 拒绝原因：数据被拒绝的原因（如"重复事件"）
     ,device_download_time         -- 设备下载时间：应用从应用商店下载完成的时间
     ,keyword_match_type           -- 关键词匹配类型：广告关键词与用户搜索的匹配方式（如"广泛匹配"、"精确匹配"）
     ,contributor1_match_type      -- 辅助归因1匹配类型：首次互动与转化的匹配方式
     ,contributor2_match_type      -- 辅助归因2匹配类型：第二次互动与转化的匹配方式
     ,device_model                 -- 设备型号：具体的设备型号（如"iPhone15,3"、"Xiaomi 23117RK53C"）
     ,monetization_network         -- 变现网络：应用内广告变现的合作网络（如AdMob、AdColony）
     ,segment                      -- 用户分群：广告主定义的用户分群标签（如"高价值用户"）
     ,is_lat                       -- 有限广告追踪：用户开启限制广告追踪（LAT）时为True（隐私保护场景）
     ,gp_referrer                  -- Google Play来源：安装包的Referrer信息（用于追踪应用商店安装来源）
     ,blocked_reason_value         -- 阻止原因值：触发阻止规则的具体字段值（如被屏蔽的IP地址）
     ,store_product_page           -- 应用商店产品页：用户访问的应用商店详情页URL
     ,device_category              -- 设备类别：设备类型分类（如"手机"、"平板"、"可穿戴设备"）
     ,app_type                     -- 应用类型：应用分类（如"电商"、"社交"、"游戏"）
     ,rejected_reason_value        -- 拒绝原因值：触发拒绝规则的具体字段值（如重复的event_id）
     ,ad_unit                      -- 广告单元：广告展示的具体单元ID（用于广告变现分析）
     ,keyword_id                   -- 关键词ID：广告平台中关键词的唯一标识符
     ,placement                    -- 广告位：广告在应用内的展示位置（如"首页顶部"、"详情页底部"）
     ,network_account_id           -- 网络账号ID：广告主在广告平台的账号ID（用于关联后台数据）
     ,install_app_store            -- 安装应用商店：应用下载来源的应用商店名称（如"Google Play"、"Apple App Store"）
     ,amazon_aid                   -- 亚马逊广告ID：亚马逊设备的广告标识符（仅亚马逊设备）
     ,att                          -- iOS隐私权限：用户是否允许广告跟踪（App Tracking Transparency）
     ,engagement_type              -- 互动类型：用户与广告的具体互动形式（如"点击链接"、"观看视频"）
     ,gdpr_applies                 -- GDPR适用标记：用户是否属于GDPR管辖区域（True/False）
     ,ad_user_data_enabled         -- 广告用户数据启用：是否启用用户数据用于广告个性化
     ,ad_personalization_enabled   -- 广告个性化启用：是否启用广告个性化投放,
     , ${ods_partition}                      AS source_inst
     , `current_timestamp`()                 AS load_time
     , DATE_FORMAT(event_time, 'yyyy-MM-dd') AS ds
FROM sahm_ods.ods_ksa_appsflyer_in_app_events_report_di t1
left join sahm_dwd.dwd_sas_pub_country_df t2
on t1.country_code = t2.alpha2_code
WHERE ds = ${ods_partition}
  AND LOWER(event_time) != 'event time';