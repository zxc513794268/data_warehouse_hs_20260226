from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
from utils.callback import success_callback
from airflow.operators.python_operator import BranchPythonOperator, PythonOperator
import os
from functools import partial
from airflow.hooks.hive_hooks import HiveServer2Hook
from utils.feishu_bot import send_to_feishu

from utils.developer import OpenId

# 需修改变量-start
sqoop_script_dir = Variable.get("sqoop_script")
dwd_script_dir = Variable.get("dwd_script")
sync_type = Variable.get("sync_type")
os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
# 需修改变量-end


default_args = {
    'owner': 'airflow',
    'depends_on_past': True,
    'start_date': datetime(2020, 1, 1),
    'retries': 50,
    'priority_weight': 6,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
}
dag = DAG(
    'DWH-KSA-ODS-DWD-MANUAL-HQ-ES',
    default_args=default_args,
    schedule_interval="30 03 * * *",
    concurrency=10,
)

start = DummyOperator(
    task_id='start',
    dag=dag
)

end = DummyOperator(
    task_id='end',
    dag=dag
)
mid = DummyOperator(
    task_id='mid',
    dag=dag
)

conf_no_check = {
    'ods_ksa_es_ksa_data_analyzer': {'table': 'dwd_sas_trd_market_visit_log_di', 'weight': 10}
}


def feishu_hq_cnt(**kwargs):
    hive_hook = HiveServer2Hook(hiveserver2_conn_id='hive_server_ro')
    execution_date = kwargs.get('ds')
    query_sql = f'''
    SELECT cnt_curr
         , cnt_last_week
         , cnt_yst
         , DATE_SUB('{execution_date}', 7) AS last_week_day
         , DATE_SUB('{execution_date}', 1) AS yesterday
    FROM (SELECT COUNT(*)
                     AS cnt_curr
          FROM sahm_dwd.dwd_sas_trd_market_visit_log_di
          WHERE ds = '{execution_date}') curr
         CROSS JOIN (SELECT COUNT(*) AS cnt_last_week
                     FROM sahm_dwd.dwd_sas_trd_market_visit_log_di
                     WHERE ds = DATE_SUB('{execution_date}', 7)) lst
         CROSS JOIN (SELECT COUNT(*)
                                AS cnt_yst
                     FROM sahm_dwd.dwd_sas_trd_market_visit_log_di
                     WHERE ds = DATE_SUB('{execution_date}', 1)) yst
    '''
    print(f'query_sql:{query_sql}')
    result = hive_hook.get_results(query_sql)['data'][0]
    cnt_curr = result[0]
    cnt_last_week = result[1]
    cnt_yst = result[2]
    last_week_day = result[3]
    yesterday = result[4]
    print(result)
    title = f"✨【{curr_env}】行情数据量统计"
    inc_wk = f"\n较上周增长：{cnt_curr - cnt_last_week}，增长率：{round((cnt_curr - cnt_last_week) / cnt_last_week * 100, 2)}%" if cnt_last_week > 0 else ''
    inc_day = (f"\n较昨日增长：{cnt_curr - cnt_yst}，增长率："
               f"{round((cnt_curr - cnt_yst) / cnt_yst * 100, 2)}%") if cnt_yst > 0 else ''
    feishu_content = f'''当天{execution_date}数据量: {cnt_curr}
上周{last_week_day}数据量: {cnt_last_week}{inc_wk}
昨日{yesterday}数据量: {cnt_yst}{inc_day}
    '''
    group_name = 'group_hq_cnt'
    msg_level = 'INFO'
    at_dict = {
        "tag": "div",
        "text": {
            "content": f"<at id={OpenId.Seven.value}></at>",
            "tag": "lark_md",
        }
    }
    feishu_conf = {'title': title, 'feishu_content': feishu_content, 'group_name': group_name,
                   'msg_level': msg_level, 'at_dict': at_dict}
    send_to_feishu(feishu_conf)


feishu_hq_cnt_task = PythonOperator(
    task_id='feishu_hq_cnt',
    dag=dag,
    provide_context=True,
    python_callable=feishu_hq_cnt
)

for first_table in conf_no_check.keys():
    second = conf_no_check.get(first_table)
    second_table = second.get('table')
    weight = second.get('weight')
    retries = 3 if first_table == 'ods_ksa_appsflyer_in_app_events_report_di' else 50
    first_task = BashOperator(
        task_id=first_table,
        dag=dag,
        retries=retries,
        priority_weight=int(weight),
        execution_timeout=timedelta(seconds=9000),
        on_success_callback=success_callback,
        bash_command=f"sh {sqoop_script_dir}/{first_table}.sh" + " {{ ds }} " + f" {curr_env} {sync_type}"
    )
    second_task = BashOperator(
        task_id=second_table,
        dag=dag,
        priority_weight=int(weight),
        execution_timeout=timedelta(seconds=3000),
        on_success_callback=success_callback,
        bash_command=f"sh {dwd_script_dir}/{second_table}.sh " + "{{ ds }} " + f" {curr_env} {sync_type}"
    )
    start >> first_task >> second_task >> mid
mid >> feishu_hq_cnt_task >> end

if __name__ == "__main__":
    dag.cli()
