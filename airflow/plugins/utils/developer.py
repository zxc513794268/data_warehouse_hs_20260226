"""
@author:      junpeng.quan
@time:        2022/7/26 17:10
@version:     1.0.0
@description: 开发人员电话,为airflow电话告警使用
"""
from enum import Enum


class Developer(Enum):
    Aluka = '13670292643'  # 龙佟佟
    Byron = '13407142638'  # 吴佰祥
    Chenry = '13657339586'  # 陈荣炎
    Wayne = '16620889876'  # 王伟男
    Seven = '13544119363'  # 牛黎鹏
    Phil = '18810418101'  # 高鹏飞
    Junpeng = '18538957158'  # 全俊鹏
    Jacci = '13244849636'  # 谢慕容
    Louzhu = '18389592120'  # 欧阳禄贞
    Louzhu_dx = '19167615527'  # 欧阳禄贞


class OpenId(Enum):
    Seven = 'ou_628e921a3d327739efd0edcb13748da9'  # 牛黎鹏
    Louzhu = 'ou_5bb7464b6f732ab6f33a4d0fa3f85500'  # 楼主
    Jacci = 'ou_850ce5d039c30560275e18e707637ca4'  # 慕容
    Phil = 'ou_2819dff629d6567a01282fe14909da1b'  # 鹏飞
    Kaden = 'ou_cf048ad2b3fcdb7726dd8260077c62ec'  # 杨矿
    Byron = 'ou_dc9066935cef51d24e94b1f3d7499ce9'  # 佰祥
    Junpeng = 'ou_633c6595bc91212d569f67ec258ec85e'  # 俊鹏
    Theo = 'ou_0416adb8fe47651a3bdeed3e0220a67b'  # 曾思勇


class FeishuGroup(Enum):
    GROUP_COMMON = 'group_common'  # 通用监控告警群
    GROUP_DATA_CNT = 'group_data_cnt'  # 表数据量监控告警群
    GROUP_INVOICE = 'group_invoice'  # 发票监控群
    GROUP_SETTLEMENT_DAY = 'group_settlement_day'  # 交易确认书告警群
    GROUP_INVOICE_SETTLEMENT = 'group_invoice_settlement'  # 发票、交易确认书数据监控告警群
    GROUP_CORE_STAT = 'group_core_stat'  # 沙特核心指标播报群
    GROUP_SETTLE_FINISH = 'group_settle_finish'  # 沙股日切完成通知群
    GROUP_DWD_DIM_DWS = 'group_dwd_dim_dws'  # dwd、dim、dws层数据监控告警群
    GROUP_TELEMARKET = 'group_telemarket'  # 电销数据播报
    GROUP_HQ_CNT = 'group_hq_cnt'  # 行情数据量播报-生产
