from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from utils.callback import success_callback_t0
from airflow.operators.dummy_operator import DummyOperator
from utils.developer import Developer
from utils.feishu_bot import send_to_feishu
from airflow.operators.python_operator import BranchPythonOperator, PythonOperator
from airflow.hooks.mysql_hook import MySqlHook
from airflow.exceptions import AirflowException
# from datahub_provider.lineage.datahub import DatahubLineageBackend
import random, time
import os
from utils.trade_bit import checkSettleDayUST0

os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2020, 11, 3),
    'retries': 60,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    'on_success_callback': success_callback_t0,
}

dag = DAG(
    'DWH-KSA-SETTLE-BIT-T0-US',
    default_args=default_args,
    schedule_interval="27 09 * * *",
    concurrency=4,
)

skip = DummyOperator(
    task_id='skip',
    dag=dag
)

start = DummyOperator(
    task_id='start',
    dag=dag
)
end = DummyOperator(
    task_id='end',
    dag=dag
)
settle = DummyOperator(
    task_id='settle',
    dag=dag
)


def checkSettleDayHK(**kwargs):
    today = kwargs.get('ds_nodash')
    sqls = '''SELECT trade_day_bit&1 from orionbroker.muster_trade_date_plan where present_date='{ds}' '''.format(
        ds=today)
    print(sqls)
    with MySqlHook(mysql_conn_id='orionbroker_ro').get_cursor() as cursor:
        cursor.execute(sqls)
        result = cursor.fetchall()
        if int(result[0][0]) == 1:
            print("%s 为港股清算日" % (today))
            return 'checkSettleBitHK'
        else:
            print("%s 不为港股清算日，跳过" % (today))
            return 'end'



def checkSettleBitHK(**kwargs):
    nodash = kwargs.get('ds_nodash')
    print("开始检查港股是否清算完成:%s" % nodash)
    message = []
    for i in range(0, 10):
        message = []
        with MySqlHook(mysql_conn_id='orionbroker_ro').get_cursor() as cursor:
            cursor.execute(
                "SELECT settled_bit&1 from orionbroker.muster_trade_date_plan where present_date='%s'" % nodash)
            result = cursor.fetchall()
        result = result[0] if result else [1]
        if result[0] != 1:
            message.append("港股市场未清算完-%s" % (result[0]))
        if not message:
            print("港股清算完成-%s" % (result[0]))
            break
        print(",".join(message))
        time.sleep(60)
    if message:
        raise AirflowException(",".join(message))


def checkSettleBitUST0(**kwargs):
    next_nodash = kwargs.get('next_ds_nodash')
    print("开始检查美股是否清算完成:%s" % next_nodash)
    message = []
    #clear_sql = f""" SELECT  settled_bit&2,update_time_utc,present_date
    #            from orionbroker.muster_trade_date_plan
    #            where present_date in (
    #                SELECT MAX(present_date)
    #                FROM orionbroker.muster_trade_date_plan
    #                WHERE trade_day_bit & 2 = 2
    #                  AND present_date < '{next_nodash}' )
    #            """

    clear_sql = f"""
        select if(is_cleared>0,2,0) as settle_day_flag,update_time,natural_date as present_date from orionbroker.trading_calendar_date where natural_date in  (select max(natural_date) from orionbroker.trading_calendar_date where natural_date<'{next_nodash}' and trading_calendar_type in (2) and  trading_day_type in (1,2) ) and trading_calendar_type in (2)
    """
    print(f'clear_sql:{clear_sql}')
    for i in range(0, 40):
        message = []
        with MySqlHook(mysql_conn_id='orionbroker_ro').get_cursor() as cursor:
            cursor.execute(clear_sql)
            result = cursor.fetchall()
        result = result[0] if result else [1]
        if result[0] != 2:
            message.append("美股市场未清算完-%s" % (result[0]))
        if not message:
            print("美股清算完成-%s" % (result[0]))
            title = f"✨【{curr_env}】环境美股清算完成通知"
            feishu_content = f'''{next_nodash}清算美股{result[2]}日数据已完成
美股清算完成时间:{result[1]}'''
            group_name = 'group_settle_finish'
            msg_level = 'INFO'
            feishu_conf = {'title': title, 'feishu_content': feishu_content, 'group_name': group_name, 'msg_level': msg_level}
            send_to_feishu(feishu_conf)

            break
        print(",".join(message))
        time.sleep(60 * 5)
    if message:
        raise AirflowException(",".join(message))


def checkSettleDayT0(**kwargs):
    today = kwargs.get('next_ds_nodash')
    trade_day_sql = '''SELECT IF(trade_day_bit> 1 OR settle_day_bit > 1, 1, 0) settle_day_flag from orionbroker.muster_trade_date_plan where present_date='{next_ds}' '''.format(
        next_ds=today)
    print(f"判断是否清算日sql:{trade_day_sql}")
    with MySqlHook(mysql_conn_id='orionbroker_ro').get_cursor() as cursor:
        cursor.execute(trade_day_sql)
        result = cursor.fetchall()
        if int(result[0][0]) > 0:
            print("%s 为清算日" % (today))
            return 'settle'
        else:
            print("%s 不为清算日，跳过" % (today))
            return 'end'


def checkSettleBitSAT0(**kwargs):
    next_nodash = kwargs.get('next_ds_nodash')
    print("开始检查营业日是否日切完成:%s" % next_nodash)
    import datetime
    message = []
    check_clear_status_sql = "SELECT status,update_time_utc from orionbroker.balance_log_date_plan where balance_log_date='%s' " % next_nodash
    print(f"检查日切是否完成sql:{check_clear_status_sql}")
    for i in range(0, 40):
        message = []
        with MySqlHook(mysql_conn_id='orionbroker_ro').get_cursor() as cursor:
            cursor.execute(check_clear_status_sql)
            result = cursor.fetchall()
        result = result[0] if result else [1]
        if result[0] != 9:
            message.append("营业日未日切完成-%s" % (result[0]))
            current_time = datetime.datetime.now()
            if current_time.hour >= 18 and i % 2 == 0:
                body = (
                    f"""{{"AlarmType":"WARN","AlarmMsg":"Region[SAHM],当前时间：{current_time},营业日还未日切完成[{next_nodash}],请及时关注!"}}""")
                # dingbot_msg('WARN',body)
        if not message:
            print("营业日日切完成-%s" % (result[0]))
            current_time = datetime.datetime.now()
            body = (
                f"""{{"AlarmType":"INFO","AlarmMsg":"Region[SAHM],营业日日切完成[{next_nodash}],发生时间：{current_time}"}}""")
            # dingbot_msg('INFO',body)
            title = f"✨【{curr_env}】环境日切完成通知"
            feishu_content = f'''{next_nodash}日切已完成
日切完成时间:{result[1]}'''
            group_name = 'group_settle_finish'
            msg_level = 'INFO'
            feishu_conf = {'title': title, 'feishu_content': feishu_content, 'group_name': group_name, 'msg_level': msg_level}
            send_to_feishu(feishu_conf)
            break
        print(",".join(message))
        time.sleep(60 * 5)
    if message:
        raise AirflowException(",".join(message))


#
# checkSettleDayHK = BranchPythonOperator(
#     task_id='checkSettleDayHK',
#     dag=dag,
#     provide_context=True,
#     python_callable=checkSettleDayHK
# )
#
# checkSettleDayUS = BranchPythonOperator(
#     task_id='checkSettleDayUS',
#     dag=dag,
#     provide_context=True,
#     python_callable=checkSettleDayUS
# )

checkSettleDayUST0 = BranchPythonOperator(
    task_id='checkSettleDayUST0',
    dag=dag,
    provide_context=True,
    python_callable=checkSettleDayUST0
)
#
# checkClearHK = PythonOperator(
#     task_id='checkSettleBitHK',
#     dag=dag,
#     provide_context=True,
#     python_callable=checkSettleBitHK
#  )
#
# checkClearUS = PythonOperator(
#     task_id='checkSettleBitUS',
#     dag=dag,
#     provide_context=True,
#     python_callable=checkSettleBitUS
#  )

checkClearUST0 = PythonOperator(
    task_id='checkSettleBitUST0',
    dag=dag,
    provide_context=True,
    python_callable=checkSettleBitUST0,
)

start >> checkSettleDayUST0
checkSettleDayUST0 >> settle
checkSettleDayUST0 >> skip

# settle >> checkSettleDayHK
# checkSettleDayHK >> end
# checkSettleDayHK  >> checkClearHK


# settle >> checkSettleDayUS
# checkSettleDayUS  >>  end
# checkSettleDayUS  >>  checkClearUS

settle >> checkClearUST0 >> end

if __name__ == '__main__':
    dag.cli()
